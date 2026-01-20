package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/redis/go-redis/v9"

	"github.com/eternal-sun/backend/internal/config"
	"github.com/eternal-sun/backend/internal/handler"
	"github.com/eternal-sun/backend/pkg/game"
)

func main() {
	// Load .env file if exists
	godotenv.Load()

	// Load configuration
	cfg := config.Load()

	// Initialize Redis client
	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr(),
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})

	// Verify Redis connection
	ctx := context.Background()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Printf("Warning: Redis connection failed: %v (continuing without Redis)", err)
		redisClient = nil
	} else {
		log.Println("Connected to Redis")
	}

	// Initialize game manager
	gameManager := game.NewGameManager(redisClient, cfg.Server.InstanceID)
	defer gameManager.Shutdown()

	// Initialize Echo
	e := echo.New()
	e.HideBanner = true

	// Middleware
	e.Use(middleware.Logger())
	e.Use(middleware.Recover())
	e.Use(middleware.CORSWithConfig(middleware.CORSConfig{
		AllowOrigins: []string{"*"},
		AllowMethods: []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions},
		AllowHeaders: []string{echo.HeaderOrigin, echo.HeaderContentType, echo.HeaderAccept, echo.HeaderAuthorization},
	}))

	// Health check
	e.GET("/health", func(c echo.Context) error {
		return c.JSON(http.StatusOK, map[string]interface{}{
			"status":     "healthy",
			"instanceId": cfg.Server.InstanceID,
			"roomCount":  gameManager.GetRoomCount(),
		})
	})

	// WebSocket handler
	wsHandler := handler.NewWebSocketHandler(gameManager)
	e.GET("/ws", wsHandler.HandleConnection)

	// API routes
	api := e.Group("/api/v1")

	// Room management (for hosts)
	api.POST("/rooms", func(c echo.Context) error {
		var req struct {
			HostID        string               `json:"hostId"`
			QuizID        string               `json:"quizId"`
			Questions     []game.QuestionConfig `json:"questions"`
			AllowLateJoin bool                 `json:"allowLateJoin"`
			MaxPlayers    int                  `json:"maxPlayers"`
		}
		if err := c.Bind(&req); err != nil {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		}

		room, err := gameManager.CreateRoom(game.RoomConfig{
			HostID:        req.HostID,
			QuizID:        req.QuizID,
			Questions:     req.Questions,
			AllowLateJoin: req.AllowLateJoin,
			MaxPlayers:    req.MaxPlayers,
		})
		if err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}

		return c.JSON(http.StatusCreated, map[string]string{
			"code":   room.Code,
			"hostId": room.HostID,
		})
	})

	api.GET("/rooms/:code", func(c echo.Context) error {
		code := c.Param("code")
		room, ok := gameManager.GetRoom(code)
		if !ok {
			return c.JSON(http.StatusNotFound, map[string]string{"error": "Room not found"})
		}
		return c.JSON(http.StatusOK, map[string]interface{}{
			"code":        room.Code,
			"state":       room.GetState(),
			"playerCount": room.GetPlayerCount(),
		})
	})

	api.DELETE("/rooms/:code", func(c echo.Context) error {
		code := c.Param("code")
		gameManager.CloseRoom(code)
		return c.NoContent(http.StatusNoContent)
	})

	// Graceful shutdown
	go func() {
		if err := e.Start(":" + cfg.Server.Port); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	log.Printf("Server started on port %s (Instance: %s)", cfg.Server.Port, cfg.Server.InstanceID)

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := e.Shutdown(ctx); err != nil {
		log.Fatal("Server forced to shutdown:", err)
	}

	log.Println("Server exited")
}
