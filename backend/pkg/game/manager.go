package game

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// GameManager manages all active game rooms on this instance
type GameManager struct {
	mu         sync.RWMutex
	rooms      map[string]*GameRoom
	redis      *redis.Client
	instanceID string
	ctx        context.Context
	cancel     context.CancelFunc
}

// NewGameManager creates a new game manager
func NewGameManager(redisClient *redis.Client, instanceID string) *GameManager {
	ctx, cancel := context.WithCancel(context.Background())
	gm := &GameManager{
		rooms:      make(map[string]*GameRoom),
		redis:      redisClient,
		instanceID: instanceID,
		ctx:        ctx,
		cancel:     cancel,
	}
	go gm.listenToGlobalPubSub()
	return gm
}

// CreateRoom generates a new room with unique PIN
func (gm *GameManager) CreateRoom(cfg RoomConfig) (*GameRoom, error) {
	code, err := gm.generateUniqueCode()
	if err != nil {
		return nil, err
	}
	room := NewGameRoom(code, cfg, gm.redis, gm.instanceID)
	gm.mu.Lock()
	gm.rooms[code] = room
	gm.mu.Unlock()
	go room.Run()
	if gm.redis != nil {
		ctx := context.Background()
		gm.redis.HSet(ctx, "active_rooms", code, gm.instanceID)
		gm.redis.Expire(ctx, "active_rooms", 3*time.Hour)
	}
	go gm.subscribeToRoom(code)
	return room, nil
}

// GetRoom retrieves a room by code
func (gm *GameManager) GetRoom(code string) (*GameRoom, bool) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()
	room, ok := gm.rooms[code]
	return room, ok
}

// CloseRoom removes and cleans up a room
func (gm *GameManager) CloseRoom(code string) {
	gm.mu.Lock()
	room, ok := gm.rooms[code]
	if ok {
		room.Stop()
		delete(gm.rooms, code)
	}
	gm.mu.Unlock()
	if gm.redis != nil {
		ctx := context.Background()
		gm.redis.HDel(ctx, "active_rooms", code)
	}
}

// GetRoomCount returns the number of active rooms
func (gm *GameManager) GetRoomCount() int {
	gm.mu.RLock()
	defer gm.mu.RUnlock()
	return len(gm.rooms)
}

// Shutdown gracefully shuts down the game manager
func (gm *GameManager) Shutdown() {
	gm.cancel()
	gm.mu.Lock()
	for _, room := range gm.rooms {
		room.Stop()
	}
	gm.rooms = make(map[string]*GameRoom)
	gm.mu.Unlock()
}

func (gm *GameManager) generateUniqueCode() (string, error) {
	ctx := context.Background()
	for attempts := 0; attempts < 10; attempts++ {
		n, err := rand.Int(rand.Reader, big.NewInt(900000))
		if err != nil {
			return "", err
		}
		code := fmt.Sprintf("%06d", n.Int64()+100000)
		gm.mu.RLock()
		_, existsLocal := gm.rooms[code]
		gm.mu.RUnlock()
		if existsLocal {
			continue
		}
		if gm.redis != nil {
			exists, _ := gm.redis.HExists(ctx, "active_rooms", code).Result()
			if exists {
				continue
			}
		}
		return code, nil
	}
	return "", fmt.Errorf("failed to generate unique code")
}

func (gm *GameManager) subscribeToRoom(code string) {
	if gm.redis == nil {
		return
	}
	channel := fmt.Sprintf("game:%s", code)
	pubsub := gm.redis.Subscribe(gm.ctx, channel)
	defer pubsub.Close()
	for {
		select {
		case <-gm.ctx.Done():
			return
		case msg, ok := <-pubsub.Channel():
			if !ok {
				return
			}
			var event PubSubEvent
			if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
				continue
			}
			if event.InstanceID == gm.instanceID {
				continue
			}
			gm.handleCrossInstanceEvent(event)
		}
	}
}

func (gm *GameManager) handleCrossInstanceEvent(event PubSubEvent) {
	room, ok := gm.GetRoom(event.RoomCode)
	if !ok {
		return
	}
	switch event.Type {
	case "state_changed":
		if newState, ok := event.Payload.(string); ok {
			room.TransitionTo(GameState(newState))
		}
	case "answer_submitted":
		room.Broadcast(Message{Type: MsgTypeAnswerCount, Payload: map[string]int{"answered": room.GetPlayerCount(), "total": room.GetPlayerCount()}})
	}
}

func (gm *GameManager) listenToGlobalPubSub() {
	if gm.redis == nil {
		return
	}
	pubsub := gm.redis.Subscribe(gm.ctx, "game:global")
	defer pubsub.Close()
	for {
		select {
		case <-gm.ctx.Done():
			return
		case <-pubsub.Channel():
		}
	}
}

func (gm *GameManager) CheckRoomExists(code string) bool {
	if _, ok := gm.GetRoom(code); ok {
		return true
	}
	if gm.redis != nil {
		ctx := context.Background()
		exists, _ := gm.redis.HExists(ctx, "active_rooms", code).Result()
		return exists
	}
	return false
}
