package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"golang.org/x/time/rate"

	"go-scheduler/internal/node"
	"go-scheduler/pkg/models"
)

type Handler struct {
	nodeManager *node.Manager
	client      *http.Client
	limiter     *rate.Limiter
	semaphore   chan struct{}
}

func NewHandler(nm *node.Manager, maxConcurrency int) *Handler {
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 10,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}

	return &Handler{
		nodeManager: nm,
		client: &http.Client{
			Timeout:   60 * time.Second,
			Transport: transport,
		},
		limiter:   rate.NewLimiter(rate.Limit(100), 200),
		semaphore: make(chan struct{}, maxConcurrency),
	}
}

func (h *Handler) HandleProxy(c *gin.Context) {
	if !h.limiter.Allow() {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
		return
	}

	var req struct {
		URL       string            `json:"url" binding:"required"`
		Method    string            `json:"method"`
		Headers   map[string]string `json:"headers"`
		Body      string            `json:"body"`
		RefreshIP bool              `json:"refresh_ip"`
		Timeout   int               `json:"timeout"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.Method == "" {
		req.Method = "GET"
	}

	timeout := 60 * time.Second
	if req.Timeout > 0 {
		timeout = time.Duration(req.Timeout) * time.Second
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
	defer cancel()

	select {
	case h.semaphore <- struct{}{}:
		defer func() { <-h.semaphore }()
	case <-ctx.Done():
		c.JSON(http.StatusRequestTimeout, gin.H{"error": "request queue timeout"})
		return
	}

	node := h.nodeManager.GetIdleNode()
	if node == nil {
		coolingCount := h.nodeManager.GetCoolingNodeCount()
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error":         "no available nodes",
			"queue_size":    len(h.semaphore),
			"cooling_nodes": coolingCount,
		})
		return
	}

	h.nodeManager.SetNodeStatus(node.ID, models.NodeStatusBusy)
	defer h.nodeManager.SetNodeStatus(node.ID, models.NodeStatusIdle)

	proxyReq := models.ProxyRequest{
		ID:        uuid.New().String(),
		Method:    req.Method,
		URL:       req.URL,
		Headers:   req.Headers,
		Body:      req.Body,
		RefreshIP: req.RefreshIP,
	}

	resp, err := h.forwardRequest(ctx, node.GatewayURL, proxyReq)
	if err != nil {
		h.nodeManager.MarkNodeFailed(node.ID)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   err.Error(),
			"node_id": node.ID,
		})
		return
	}

	h.nodeManager.ResetNodeFailCount(node.ID)
	resp.NodeID = node.ID
	c.JSON(http.StatusOK, resp)
}

func (h *Handler) forwardRequest(ctx context.Context, gatewayURL string, req models.ProxyRequest) (*models.ProxyResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", gatewayURL+"/proxy", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Connection", "keep-alive")

	resp, err := h.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	var proxyResp models.ProxyResponse
	if err := json.Unmarshal(respBody, &proxyResp); err != nil {
		return nil, fmt.Errorf("parse response: %w, body: %s", err, string(respBody[:min(200, len(respBody))]))
	}

	return &proxyResp, nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (h *Handler) RegisterNode(c *gin.Context) {
	var req models.RegisterNodeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	node := h.nodeManager.Register(req.NodeID, req.GatewayURL)
	c.JSON(http.StatusOK, gin.H{
		"status":  "registered",
		"node_id": node.ID,
	})
}

func (h *Handler) NodeStatus(c *gin.Context) {
	var req models.NodeStatusUpdate
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.Status == "cooling" {
		ok := h.nodeManager.SetNodeCooling(req.NodeID, req.Reason, req.Duration)
		if ok {
			c.JSON(http.StatusOK, gin.H{"status": "ok", "node_status": "cooling"})
		} else {
			c.JSON(http.StatusNotFound, gin.H{"error": "node not found"})
		}
	} else if req.Status == "available" {
		ok := h.nodeManager.SetNodeAvailable(req.NodeID)
		if ok {
			c.JSON(http.StatusOK, gin.H{"status": "ok", "node_status": "idle"})
		} else {
			c.JSON(http.StatusNotFound, gin.H{"error": "node not found"})
		}
	} else {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid status"})
	}
}

func (h *Handler) Heartbeat(c *gin.Context) {
	nodeID := c.Query("node_id")
	if nodeID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "node_id required"})
		return
	}

	if h.nodeManager.Heartbeat(nodeID) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	} else {
		c.JSON(http.StatusNotFound, gin.H{"error": "node not found"})
	}
}

func (h *Handler) ListNodes(c *gin.Context) {
	nodes := h.nodeManager.GetAllNodes()
	c.JSON(http.StatusOK, gin.H{
		"nodes":           nodes,
		"available_count": h.nodeManager.GetAvailableNodeCount(),
		"cooling_count":   h.nodeManager.GetCoolingNodeCount(),
		"queue_size":      len(h.semaphore),
	})
}

func (h *Handler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":          "ok",
		"available_nodes": h.nodeManager.GetAvailableNodeCount(),
		"cooling_nodes":   h.nodeManager.GetCoolingNodeCount(),
		"queue_size":      len(h.semaphore),
		"rate_limit":      h.limiter.Limit(),
	})
}
