package handler

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/labstack/echo/v4"

	"github.com/eternal-sun/backend/pkg/game"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins in development
	},
}

// WebSocketHandler handles WebSocket connections for the game
type WebSocketHandler struct {
	gameManager *game.GameManager
}

// NewWebSocketHandler creates a new WebSocket handler
func NewWebSocketHandler(gm *game.GameManager) *WebSocketHandler {
	return &WebSocketHandler{gameManager: gm}
}

// HandleConnection handles incoming WebSocket connections
func (h *WebSocketHandler) HandleConnection(c echo.Context) error {
	conn, err := upgrader.Upgrade(c.Response(), c.Request(), nil)
	if err != nil {
		return err
	}
	defer conn.Close()

	// Create a temporary player ID (will be replaced on join)
	playerID := uuid.New().String()

	// Set up read deadline for ping/pong
	conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	var currentRoom *game.GameRoom
	var currentPlayer *game.Player

	// Message read loop
	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if currentRoom != nil && currentPlayer != nil {
				currentRoom.HandleDisconnect(currentPlayer.ID)
			}
			break
		}

		var msg struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(message, &msg); err != nil {
			h.sendError(conn, "INVALID_MESSAGE", "Invalid message format")
			continue
		}

		switch msg.Type {
		case game.MsgTypePing:
			h.sendMessage(conn, game.Message{Type: game.MsgTypePong})

		case game.MsgTypeJoinRoom:
			currentRoom, currentPlayer, err = h.handleJoinRoom(conn, msg.Payload, playerID)
			if err != nil {
				h.sendError(conn, "JOIN_FAILED", err.Error())
			}

		case game.MsgTypeSubmitAnswer:
			if currentRoom == nil || currentPlayer == nil {
				h.sendError(conn, "NOT_IN_ROOM", "Not in a room")
				continue
			}
			h.handleSubmitAnswer(currentRoom, currentPlayer.ID, msg.Payload)

		case game.MsgTypeHostStartGame:
			if currentRoom == nil {
				h.sendError(conn, "NOT_IN_ROOM", "Not in a room")
				continue
			}
			h.handleHostStartGame(currentRoom, playerID)

		case game.MsgTypeHostNextQuestion:
			if currentRoom == nil {
				h.sendError(conn, "NOT_IN_ROOM", "Not in a room")
				continue
			}
			h.handleHostNextQuestion(currentRoom, playerID)

		case game.MsgTypeHostShowLeaderboard:
			if currentRoom == nil {
				h.sendError(conn, "NOT_IN_ROOM", "Not in a room")
				continue
			}
			h.handleHostShowLeaderboard(currentRoom, playerID)

		case game.MsgTypeHostKickPlayer:
			if currentRoom == nil {
				h.sendError(conn, "NOT_IN_ROOM", "Not in a room")
				continue
			}
			h.handleHostKickPlayer(currentRoom, playerID, msg.Payload)
		}
	}

	return nil
}

func (h *WebSocketHandler) handleJoinRoom(conn *websocket.Conn, payload json.RawMessage, playerID string) (*game.GameRoom, *game.Player, error) {
	var req struct {
		RoomCode  string `json:"roomCode"`
		Nickname  string `json:"nickname"`
		AvatarID  string `json:"avatarId"`
		Reconnect bool   `json:"reconnect"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, nil, err
	}

	room, ok := h.gameManager.GetRoom(req.RoomCode)
	if !ok {
		return nil, nil, game.ErrPlayerNotFound
	}

	player := game.NewPlayer(playerID, req.Nickname, req.AvatarID, conn)

	if req.Reconnect {
		if err := room.HandleReconnect(playerID, player); err != nil {
			return nil, nil, err
		}
	} else {
		if err := room.AddPlayer(player); err != nil {
			return nil, nil, err
		}
	}

	// Start write pump for this player
	go h.writePump(conn, player)

	// Send join confirmation
	h.sendMessage(conn, game.Message{
		Type: game.MsgTypeRoomJoined,
		Payload: map[string]interface{}{
			"roomCode": room.Code,
			"playerId": player.ID,
			"players":  room.GetAllPlayers(),
		},
	})

	// Broadcast player joined
	room.Broadcast(game.Message{
		Type: game.MsgTypePlayersUpdated,
		Payload: map[string]interface{}{
			"players": room.GetAllPlayers(),
			"count":   room.GetPlayerCount(),
		},
	})

	return room, player, nil
}

func (h *WebSocketHandler) handleSubmitAnswer(room *game.GameRoom, playerID string, payload json.RawMessage) {
	var req struct {
		QuestionID string `json:"questionId"`
		AnswerID   string `json:"answerId"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return
	}

	result, err := room.SubmitAnswer(playerID, req.QuestionID, req.AnswerID)
	if err != nil {
		room.SendToPlayer(playerID, game.Message{Type: game.MsgTypeError, Payload: map[string]string{"message": err.Error()}})
		return
	}

	// Send feedback to the player
	q := room.GetCurrentQuestionConfig()
	room.SendToPlayer(playerID, game.Message{
		Type: game.MsgTypeAnswerFeedback,
		Payload: map[string]interface{}{
			"correct":         result.IsCorrect,
			"pointsEarned":    result.PointsEarned,
			"totalScore":      result.TotalScore,
			"streak":          result.Streak,
			"correctAnswerId": q.CorrectAnswer,
		},
	})

	// Broadcast answer count
	room.Broadcast(game.Message{
		Type: game.MsgTypeAnswerCount,
		Payload: map[string]int{
			"answered": result.AnsweredCount,
			"total":    result.TotalPlayers,
		},
	})

	// Auto-advance if all answered
	if room.HasAllAnswered() {
		room.TransitionTo(game.StateAnswerReveal)
		h.broadcastStateChange(room, game.StateAnswerReveal)
	}
}

func (h *WebSocketHandler) handleHostStartGame(room *game.GameRoom, hostID string) {
	if !room.IsHost(hostID) {
		return
	}

	// Countdown first
	room.TransitionTo(game.StateCountdown)
	h.broadcastStateChange(room, game.StateCountdown)

	// After countdown, start first question
	go func() {
		time.Sleep(3 * time.Second)
		room.TransitionTo(game.StateQuestionActive)
		h.broadcastQuestion(room)
	}()
}

func (h *WebSocketHandler) handleHostNextQuestion(room *game.GameRoom, hostID string) {
	if !room.IsHost(hostID) {
		return
	}

	if room.HasMoreQuestions() {
		room.TransitionTo(game.StateQuestionActive)
		h.broadcastQuestion(room)
	} else {
		room.TransitionTo(game.StateEnd)
		h.broadcastGameEnd(room)
	}
}

func (h *WebSocketHandler) handleHostShowLeaderboard(room *game.GameRoom, hostID string) {
	if !room.IsHost(hostID) {
		return
	}
	room.TransitionTo(game.StateLeaderboard)
	h.broadcastLeaderboard(room)
}

func (h *WebSocketHandler) handleHostKickPlayer(room *game.GameRoom, hostID string, payload json.RawMessage) {
	if !room.IsHost(hostID) {
		return
	}
	var req struct {
		PlayerID string `json:"playerId"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return
	}
	room.SendToPlayer(req.PlayerID, game.Message{Type: game.MsgTypeKicked, Payload: map[string]string{"reason": "Removed by host"}})
	room.RemovePlayer(req.PlayerID)
}

func (h *WebSocketHandler) broadcastStateChange(room *game.GameRoom, state game.GameState) {
	room.Broadcast(game.Message{
		Type:    game.MsgTypeStateChanged,
		Payload: map[string]interface{}{"state": string(state), "data": map[string]int{"seconds": 3}},
	})
}

func (h *WebSocketHandler) broadcastQuestion(room *game.GameRoom) {
	q := room.GetCurrentQuestionConfig()
	if q == nil {
		return
	}
	room.Broadcast(game.Message{
		Type: game.MsgTypeQuestion,
		Payload: map[string]interface{}{
			"questionId":     q.ID,
			"text":           q.Text,
			"options":        q.Options,
			"timeLimit":      int(q.TimeLimit.Seconds()),
			"questionNumber": room.CurrentQuestion + 1,
			"totalQuestions": room.TotalQuestions,
		},
	})
}

func (h *WebSocketHandler) broadcastLeaderboard(room *game.GameRoom) {
	entries := room.GetLeaderboard(10)
	room.Broadcast(game.Message{
		Type:    game.MsgTypeLeaderboard,
		Payload: map[string]interface{}{"entries": entries},
	})
}

func (h *WebSocketHandler) broadcastGameEnd(room *game.GameRoom) {
	entries := room.GetLeaderboard(0)
	room.Broadcast(game.Message{
		Type:    game.MsgTypeGameEnded,
		Payload: map[string]interface{}{"finalLeaderboard": entries},
	})
}

func (h *WebSocketHandler) writePump(conn *websocket.Conn, player *game.Player) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case message, ok := <-player.GetSendChannel():
			if !ok {
				conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return
			}
		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (h *WebSocketHandler) sendMessage(conn *websocket.Conn, msg game.Message) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	conn.WriteMessage(websocket.TextMessage, data)
}

func (h *WebSocketHandler) sendError(conn *websocket.Conn, code, message string) {
	h.sendMessage(conn, game.Message{
		Type:    game.MsgTypeError,
		Payload: map[string]string{"code": code, "message": message},
	})
	log.Printf("WebSocket error: %s - %s", code, message)
}
