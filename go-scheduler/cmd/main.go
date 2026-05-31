package main

import (
	"log"
	"os"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"go-scheduler/internal/node"
	"go-scheduler/internal/proxy"
)

func getEnvInt(key string, defaultValue int) int {
	if val := os.Getenv(key); val != "" {
		if v, err := strconv.Atoi(val); err == nil {
			return v
		}
	}
	return defaultValue
}

func main() {
	maxConcurrency := getEnvInt("MAX_CONCURRENCY", 50)

	nodeManager := node.NewManager(maxConcurrency)
	handler := proxy.NewHandler(nodeManager, maxConcurrency)

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			nodeManager.CleanupOfflineNodes()
		}
	}()

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(gin.LoggerWithWriter(gin.DefaultWriter, "/health", "/heartbeat"))

	r.POST("/register", handler.RegisterNode)
	r.GET("/heartbeat", handler.Heartbeat)
	r.GET("/nodes", handler.ListNodes)
	r.GET("/health", handler.Health)
	r.POST("/proxy", handler.HandleProxy)
	r.POST("/node_status", handler.NodeStatus)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("Go Scheduler starting on :%s (max concurrency: %d)", port, maxConcurrency)
	log.Printf("Battery protection: enabled")
	if err := r.Run(":" + port); err != nil {
		log.Fatal(err)
	}
}
