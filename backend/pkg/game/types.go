package game

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// GameState represents the current phase of the game
type GameState string

const (
	StateLobby          GameState = "lobby"
	StateCountdown      GameState = "countdown"
	StateQuestionActive GameState = "question_active"
	StateAnswerReveal   GameState = "answer_reveal"
	StateLeaderboard    GameState = "leaderboard"
	StateEnd            GameState = "end"
)

// Player represents a connected student in the game
type Player struct {
	ID           string    `json:"id"`
	Nickname     string    `json:"nickname"`
	AvatarID     string    `json:"avatarId"`
	Score        int64     `json:"score"`
	Streak       int       `json:"streak"`
	IsConnected  bool      `json:"isConnected"`
	JoinedAt     time.Time `json:"joinedAt"`
	LastAnswerAt time.Time `json:"-"`

	// Connection management (not serialized)
	conn *websocket.Conn
	send chan []byte
	mu   sync.RWMutex
}

// NewPlayer creates a new player instance
func NewPlayer(id, nickname, avatarID string, conn *websocket.Conn) *Player {
	return &Player{
		ID:          id,
		Nickname:    nickname,
		AvatarID:    avatarID,
		Score:       0,
		Streak:      0,
		IsConnected: true,
		JoinedAt:    time.Now(),
		conn:        conn,
		send:        make(chan []byte, 256),
	}
}

// SafeUpdateScore atomically updates player score and returns new total
func (p *Player) SafeUpdateScore(delta int64) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Score += delta
	return p.Score
}

// SafeIncrementStreak atomically increments streak and returns new value
func (p *Player) SafeIncrementStreak() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Streak++
	return p.Streak
}

// ResetStreak atomically resets streak to 0
func (p *Player) ResetStreak() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Streak = 0
}

// SetConnection updates connection with proper locking
func (p *Player) SetConnection(conn *websocket.Conn, connected bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conn = conn
	p.IsConnected = connected
}

// GetConnection returns the player's WebSocket connection
func (p *Player) GetConnection() *websocket.Conn {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.conn
}

// Send queues a message to the player (non-blocking)
func (p *Player) Send(msg []byte) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !p.IsConnected {
		return false
	}
	select {
	case p.send <- msg:
		return true
	default:
		return false // Buffer full
	}
}

// GetSendChannel returns the send channel for the write pump
func (p *Player) GetSendChannel() <-chan []byte {
	return p.send
}

// Close closes the player's send channel
func (p *Player) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.send != nil {
		close(p.send)
		p.send = nil
	}
}

// ToJSON returns JSON representation of player (safe for broadcasting)
func (p *Player) ToJSON() []byte {
	p.mu.RLock()
	defer p.mu.RUnlock()
	data, _ := json.Marshal(struct {
		ID        string `json:"id"`
		Nickname  string `json:"nickname"`
		AvatarID  string `json:"avatarId"`
		Score     int64  `json:"score"`
		Streak    int    `json:"streak"`
		Connected bool   `json:"connected"`
	}{
		ID:        p.ID,
		Nickname:  p.Nickname,
		AvatarID:  p.AvatarID,
		Score:     p.Score,
		Streak:    p.Streak,
		Connected: p.IsConnected,
	})
	return data
}

// QuestionOption represents an answer option
type QuestionOption struct {
	ID    string `json:"id"`
	Text  string `json:"text"`
	Color string `json:"color"`
}

// QuestionConfig holds settings for a question
type QuestionConfig struct {
	ID            string           `json:"id"`
	Text          string           `json:"text"`
	Options       []QuestionOption `json:"options"`
	CorrectAnswer string           `json:"correctAnswer"`
	TimeLimit     time.Duration    `json:"timeLimit"`
	Points        int              `json:"points"`
	MediaURL      string           `json:"mediaUrl,omitempty"`
}

// AnswerSubmission represents an incoming answer
type AnswerSubmission struct {
	PlayerID   string
	QuestionID string
	AnswerID   string
	Timestamp  time.Time
}

// AnswerResult contains the result of processing an answer
type AnswerResult struct {
	PlayerID       string `json:"playerId"`
	IsCorrect      bool   `json:"isCorrect"`
	PointsEarned   int64  `json:"pointsEarned"`
	TotalScore     int64  `json:"totalScore"`
	Streak         int    `json:"streak"`
	AnsweredCount  int    `json:"answeredCount"`
	TotalPlayers   int    `json:"totalPlayers"`
	ResponseTimeMs int    `json:"responseTimeMs"`
}

// LeaderboardEntry represents a player's position in the leaderboard
type LeaderboardEntry struct {
	Rank     int    `json:"rank"`
	PlayerID string `json:"playerId"`
	Nickname string `json:"nickname"`
	AvatarID string `json:"avatarId"`
	Score    int64  `json:"score"`
	Streak   int    `json:"streak"`
}

// Message is the standard WebSocket message format
type Message struct {
	Type    string      `json:"type"`
	Payload interface{} `json:"payload,omitempty"`
}

// PubSubEvent is the format for Redis Pub/Sub messages
type PubSubEvent struct {
	Type       string      `json:"type"`
	RoomCode   string      `json:"roomCode"`
	PlayerID   string      `json:"playerId,omitempty"`
	Payload    interface{} `json:"payload,omitempty"`
	InstanceID string      `json:"instanceId"`
}

// RoomConfig contains configuration for creating a new room
type RoomConfig struct {
	HostID        string
	QuizID        string
	Questions     []QuestionConfig
	AllowLateJoin bool
	MaxPlayers    int
}

// Client message types (from frontend)
const (
	MsgTypeJoinRoom         = "join_room"
	MsgTypeSubmitAnswer     = "submit_answer"
	MsgTypeHostStartGame    = "host_start_game"
	MsgTypeHostNextQuestion = "host_next_question"
	MsgTypeHostShowLeaderboard = "host_show_leaderboard"
	MsgTypeHostKickPlayer   = "host_kick_player"
	MsgTypePing             = "ping"
)

// Server message types (to frontend)
const (
	MsgTypeRoomJoined      = "room_joined"
	MsgTypePlayersUpdated  = "players_updated"
	MsgTypeStateChanged    = "state_changed"
	MsgTypeQuestion        = "question"
	MsgTypeAnswerFeedback  = "answer_feedback"
	MsgTypeAnswerCount     = "answer_count"
	MsgTypeLeaderboard     = "leaderboard"
	MsgTypeGameEnded       = "game_ended"
	MsgTypeError           = "error"
	MsgTypePong            = "pong"
	MsgTypeKicked          = "kicked"
)
