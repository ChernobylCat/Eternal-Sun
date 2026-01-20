package game

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrGameNotInProgress = errors.New("game is not in progress")
	ErrPlayerNotFound    = errors.New("player not found")
	ErrAlreadyAnswered   = errors.New("player already answered this question")
	ErrInvalidState      = errors.New("invalid game state for this action")
	ErrRoomFull          = errors.New("room is at maximum capacity")
	ErrNotHost           = errors.New("only the host can perform this action")
)

// GameRoom represents a live game session
type GameRoom struct {
	// Immutable after creation
	Code      string    `json:"code"`
	HostID    string    `json:"hostId"`
	QuizID    string    `json:"quizId"`
	CreatedAt time.Time `json:"createdAt"`

	// Mutable state - protected by mu
	mu                sync.RWMutex
	State             GameState         `json:"state"`
	CurrentQuestion   int               `json:"currentQuestion"`
	TotalQuestions    int               `json:"totalQuestions"`
	Players           map[string]*Player `json:"players"`
	CurrentAnswers    map[string]string  `json:"currentAnswers"`
	QuestionStartTime time.Time         `json:"questionStartTime"`
	AllowLateJoin     bool              `json:"allowLateJoin"`
	MaxPlayers        int               `json:"maxPlayers"`

	// Question data (loaded from quiz)
	Questions []QuestionConfig `json:"-"`

	// Channels for async operations
	broadcast   chan []byte
	stateChange chan GameState
	done        chan struct{}

	// External dependencies
	redis      *redis.Client
	instanceID string

	// Host connection
	hostConn *Player
}

// NewGameRoom creates a new game room
func NewGameRoom(code string, cfg RoomConfig, redisClient *redis.Client, instanceID string) *GameRoom {
	maxPlayers := cfg.MaxPlayers
	if maxPlayers == 0 {
		maxPlayers = 500
	}

	return &GameRoom{
		Code:            code,
		HostID:          cfg.HostID,
		QuizID:          cfg.QuizID,
		CreatedAt:       time.Now(),
		State:           StateLobby,
		CurrentQuestion: -1,
		TotalQuestions:  len(cfg.Questions),
		Players:         make(map[string]*Player),
		CurrentAnswers:  make(map[string]string),
		Questions:       cfg.Questions,
		AllowLateJoin:   cfg.AllowLateJoin,
		MaxPlayers:      maxPlayers,
		broadcast:       make(chan []byte, 256),
		stateChange:     make(chan GameState, 10),
		done:            make(chan struct{}),
		redis:           redisClient,
		instanceID:      instanceID,
	}
}

// Run starts the room's broadcast loop
func (r *GameRoom) Run() {
	for {
		select {
		case <-r.done:
			return
		case msg := <-r.broadcast:
			r.mu.RLock()
			for _, player := range r.Players {
				player.Send(msg)
			}
			r.mu.RUnlock()
		}
	}
}

// Stop gracefully stops the room
func (r *GameRoom) Stop() {
	close(r.done)
}

// SetHost sets the host connection
func (r *GameRoom) SetHost(player *Player) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hostConn = player
}

// GetHost returns the host connection
func (r *GameRoom) GetHost() *Player {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hostConn
}

// AddPlayer adds a new player to the room (thread-safe)
func (r *GameRoom) AddPlayer(player *Player) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Check capacity
	if len(r.Players) >= r.MaxPlayers {
		return ErrRoomFull
	}

	// Check if late join is allowed
	if r.State != StateLobby && !r.AllowLateJoin {
		return ErrInvalidState
	}

	r.Players[player.ID] = player

	// Sync to Redis
	go r.syncPlayerToRedis(player)

	return nil
}

// RemovePlayer removes a player from the room
func (r *GameRoom) RemovePlayer(playerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if player, ok := r.Players[playerID]; ok {
		player.Close()
		delete(r.Players, playerID)
	}
}

// GetPlayer returns a player by ID (thread-safe)
func (r *GameRoom) GetPlayer(playerID string) (*Player, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.Players[playerID]
	return p, ok
}

// GetPlayerCount returns current player count
func (r *GameRoom) GetPlayerCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.Players)
}

// GetAllPlayers returns a copy of all players
func (r *GameRoom) GetAllPlayers() []*Player {
	r.mu.RLock()
	defer r.mu.RUnlock()
	players := make([]*Player, 0, len(r.Players))
	for _, p := range r.Players {
		players = append(players, p)
	}
	return players
}

// GetState returns current game state
func (r *GameRoom) GetState() GameState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.State
}

// GetCurrentQuestionConfig returns the current question configuration
func (r *GameRoom) GetCurrentQuestionConfig() *QuestionConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.CurrentQuestion < 0 || r.CurrentQuestion >= len(r.Questions) {
		return nil
	}
	q := r.Questions[r.CurrentQuestion]
	return &q
}

// TransitionTo changes game state with validation
func (r *GameRoom) TransitionTo(newState GameState) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Validate state transition
	if !r.isValidTransition(r.State, newState) {
		return fmt.Errorf("invalid transition from %s to %s", r.State, newState)
	}

	r.State = newState

	// Handle state-specific initialization
	switch newState {
	case StateQuestionActive:
		r.CurrentQuestion++
		r.CurrentAnswers = make(map[string]string)
		r.QuestionStartTime = time.Now()
	case StateEnd:
		go r.archiveGameResults()
	}

	// Notify via channel
	select {
	case r.stateChange <- newState:
	default:
	}

	// Sync state to Redis
	go r.syncStateToRedis()

	return nil
}

// isValidTransition checks if state transition is allowed
func (r *GameRoom) isValidTransition(from, to GameState) bool {
	transitions := map[GameState][]GameState{
		StateLobby:          {StateCountdown, StateEnd},
		StateCountdown:      {StateQuestionActive},
		StateQuestionActive: {StateAnswerReveal, StateEnd},
		StateAnswerReveal:   {StateLeaderboard},
		StateLeaderboard:    {StateQuestionActive, StateEnd},
	}

	allowed, ok := transitions[from]
	if !ok {
		return false
	}

	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}

// SubmitAnswer processes a player's answer submission
func (r *GameRoom) SubmitAnswer(playerID, questionID, answerID string) (*AnswerResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Validate state
	if r.State != StateQuestionActive {
		return nil, ErrGameNotInProgress
	}

	// Check player exists
	player, ok := r.Players[playerID]
	if !ok {
		return nil, ErrPlayerNotFound
	}

	// Check if already answered
	if _, answered := r.CurrentAnswers[playerID]; answered {
		return nil, ErrAlreadyAnswered
	}

	// Validate question matches current
	if r.CurrentQuestion < 0 || r.CurrentQuestion >= len(r.Questions) {
		return nil, ErrGameNotInProgress
	}
	currentQ := r.Questions[r.CurrentQuestion]
	if currentQ.ID != questionID {
		return nil, errors.New("question ID mismatch")
	}

	// Record answer
	r.CurrentAnswers[playerID] = answerID
	now := time.Now()

	// Calculate points
	isCorrect := answerID == currentQ.CorrectAnswer

	var points int64 = 0
	if isCorrect {
		points = r.calculatePoints(now, currentQ)
		player.SafeUpdateScore(points)
		player.SafeIncrementStreak()
	} else {
		player.ResetStreak()
	}

	result := &AnswerResult{
		PlayerID:       playerID,
		IsCorrect:      isCorrect,
		PointsEarned:   points,
		TotalScore:     player.Score,
		Streak:         player.Streak,
		AnsweredCount:  len(r.CurrentAnswers),
		TotalPlayers:   len(r.Players),
		ResponseTimeMs: int(now.Sub(r.QuestionStartTime).Milliseconds()),
	}

	// Sync to Redis atomically
	go r.syncAnswerToRedis(result)

	return result, nil
}

// calculatePoints computes score based on speed
func (r *GameRoom) calculatePoints(answerTime time.Time, question QuestionConfig) int64 {
	elapsed := answerTime.Sub(r.QuestionStartTime)

	basePoints := int64(question.Points)
	maxBonus := int64(500)

	// Speed bonus: faster response = more bonus points
	ratio := 1.0 - (float64(elapsed) / float64(question.TimeLimit))
	if ratio < 0 {
		ratio = 0
	}
	speedBonus := int64(float64(maxBonus) * ratio)

	return basePoints + speedBonus
}

// HasAllAnswered checks if all players have answered
func (r *GameRoom) HasAllAnswered() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.CurrentAnswers) >= len(r.Players)
}

// GetAnswerStats returns statistics about current answers
func (r *GameRoom) GetAnswerStats() map[string]int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	stats := make(map[string]int)
	for _, answerID := range r.CurrentAnswers {
		stats[answerID]++
	}
	return stats
}

// GetLeaderboard returns top N players sorted by score
func (r *GameRoom) GetLeaderboard(limit int) []LeaderboardEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	entries := make([]LeaderboardEntry, 0, len(r.Players))
	for _, p := range r.Players {
		entries = append(entries, LeaderboardEntry{
			PlayerID: p.ID,
			Nickname: p.Nickname,
			AvatarID: p.AvatarID,
			Score:    p.Score,
			Streak:   p.Streak,
		})
	}

	// Sort by score descending
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Score > entries[j].Score
	})

	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
	}

	// Assign ranks
	for i := range entries {
		entries[i].Rank = i + 1
	}

	return entries
}

// GetPlayerRank returns a specific player's rank and score
func (r *GameRoom) GetPlayerRank(playerID string) (rank int, score int64) {
	leaderboard := r.GetLeaderboard(0) // Get full leaderboard
	for _, entry := range leaderboard {
		if entry.PlayerID == playerID {
			return entry.Rank, entry.Score
		}
	}
	return 0, 0
}

// Broadcast sends a message to all connected players
func (r *GameRoom) Broadcast(msg Message) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}

	select {
	case r.broadcast <- data:
	default:
		// Broadcast channel full, send directly
		r.mu.RLock()
		for _, player := range r.Players {
			player.Send(data)
		}
		r.mu.RUnlock()
	}
}

// BroadcastToHost sends a message only to the host
func (r *GameRoom) BroadcastToHost(msg Message) {
	r.mu.RLock()
	host := r.hostConn
	r.mu.RUnlock()

	if host != nil {
		data, _ := json.Marshal(msg)
		host.Send(data)
	}
}

// SendToPlayer sends a message to a specific player
func (r *GameRoom) SendToPlayer(playerID string, msg Message) {
	r.mu.RLock()
	player, ok := r.Players[playerID]
	r.mu.RUnlock()

	if ok {
		data, _ := json.Marshal(msg)
		player.Send(data)
	}
}

// Redis sync methods
func (r *GameRoom) syncPlayerToRedis(p *Player) {
	if r.redis == nil {
		return
	}
	ctx := context.Background()
	key := fmt.Sprintf("room:%s:players", r.Code)

	data := p.ToJSON()
	r.redis.HSet(ctx, key, p.ID, data)
	r.redis.Expire(ctx, key, 2*time.Hour)
}

func (r *GameRoom) syncStateToRedis() {
	if r.redis == nil {
		return
	}
	ctx := context.Background()
	key := fmt.Sprintf("room:%s:state", r.Code)

	r.mu.RLock()
	state := map[string]interface{}{
		"state":             string(r.State),
		"currentQuestion":   r.CurrentQuestion,
		"questionStartTime": r.QuestionStartTime.UnixMilli(),
	}
	r.mu.RUnlock()

	data, _ := json.Marshal(state)
	r.redis.Set(ctx, key, data, 2*time.Hour)

	// Publish state change event
	event := PubSubEvent{
		Type:       "state_changed",
		RoomCode:   r.Code,
		Payload:    string(r.State),
		InstanceID: r.instanceID,
	}
	eventData, _ := json.Marshal(event)
	r.redis.Publish(ctx, fmt.Sprintf("game:%s", r.Code), eventData)
}

func (r *GameRoom) syncAnswerToRedis(result *AnswerResult) {
	if r.redis == nil {
		return
	}
	ctx := context.Background()

	// Update score in Redis
	scoreKey := fmt.Sprintf("room:%s:scores", r.Code)
	r.redis.HSet(ctx, scoreKey, result.PlayerID, result.TotalScore)

	// Publish event for other instances
	event := PubSubEvent{
		Type:       "answer_submitted",
		RoomCode:   r.Code,
		PlayerID:   result.PlayerID,
		Payload:    result,
		InstanceID: r.instanceID,
	}
	data, _ := json.Marshal(event)
	r.redis.Publish(ctx, fmt.Sprintf("game:%s", r.Code), data)
}

func (r *GameRoom) archiveGameResults() {
	// TODO: Persist final results to PostgreSQL
	// This would be called when game ends
}

// HandleDisconnect marks a player as disconnected
func (r *GameRoom) HandleDisconnect(playerID string) {
	player, ok := r.GetPlayer(playerID)
	if !ok {
		return
	}

	player.SetConnection(nil, false)

	// Broadcast disconnect to others
	r.Broadcast(Message{
		Type: MsgTypePlayersUpdated,
		Payload: map[string]interface{}{
			"players": r.GetAllPlayers(),
			"count":   r.GetPlayerCount(),
		},
	})
}

// HandleReconnect restores a player's connection
func (r *GameRoom) HandleReconnect(playerID string, player *Player) error {
	existingPlayer, ok := r.GetPlayer(playerID)
	if !ok {
		return ErrPlayerNotFound
	}

	existingPlayer.SetConnection(player.GetConnection(), true)

	// Sync current state to reconnected player
	go r.syncStateToPlayer(existingPlayer)

	return nil
}

// syncStateToPlayer sends current game state to a player
func (r *GameRoom) syncStateToPlayer(player *Player) {
	r.mu.RLock()
	state := r.State
	currentQ := r.CurrentQuestion
	r.mu.RUnlock()

	// Send current state
	stateMsg := Message{
		Type: MsgTypeStateChanged,
		Payload: map[string]interface{}{
			"state": string(state),
		},
	}
	data, _ := json.Marshal(stateMsg)
	player.Send(data)

	// Send current question if active
	if state == StateQuestionActive && currentQ >= 0 && currentQ < len(r.Questions) {
		q := r.Questions[currentQ]
		// Remove correct answer for player view
		questionPayload := map[string]interface{}{
			"questionId":     q.ID,
			"text":           q.Text,
			"options":        q.Options,
			"timeLimit":      int(q.TimeLimit.Seconds()),
			"questionNumber": currentQ + 1,
			"totalQuestions": r.TotalQuestions,
		}
		questionMsg := Message{Type: MsgTypeQuestion, Payload: questionPayload}
		questionData, _ := json.Marshal(questionMsg)
		player.Send(questionData)
	}

	// Send current leaderboard
	leaderboard := r.GetLeaderboard(10)
	rank, score := r.GetPlayerRank(player.ID)
	leaderboardMsg := Message{
		Type: MsgTypeLeaderboard,
		Payload: map[string]interface{}{
			"entries":   leaderboard,
			"yourRank":  rank,
			"yourScore": score,
		},
	}
	lbData, _ := json.Marshal(leaderboardMsg)
	player.Send(lbData)
}

// IsHost checks if the given player ID is the host
func (r *GameRoom) IsHost(playerID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.HostID == playerID
}

// HasMoreQuestions checks if there are more questions
func (r *GameRoom) HasMoreQuestions() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.CurrentQuestion < len(r.Questions)-1
}
