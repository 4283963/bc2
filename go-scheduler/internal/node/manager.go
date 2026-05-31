package node

import (
	"context"
	"sync"
	"time"

	"go-scheduler/pkg/models"
)

type Manager struct {
	nodes        map[string]*models.Node
	mu           sync.RWMutex
	maxPerNode   int
	taskChan     chan *TaskRequest
	results      map[string]chan *models.ProxyResponse
	resultsMu    sync.RWMutex
}

type TaskRequest struct {
	ID         string
	Req        *models.ProxyRequest
	ResponseCh chan *models.ProxyResponse
	Ctx        context.Context
}

func NewManager(maxConcurrency int) *Manager {
	m := &Manager{
		nodes:      make(map[string]*models.Node),
		maxPerNode: 1,
		taskChan:   make(chan *TaskRequest, maxConcurrency*10),
		results:    make(map[string]chan *models.ProxyResponse),
	}

	go m.taskDispatcher()
	go m.coolingMonitor()
	return m
}

func (m *Manager) coolingMonitor() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now().Unix()
		m.mu.Lock()
		for _, node := range m.nodes {
			if node.Status == models.NodeStatusCooling && node.CoolingUntil > 0 && now >= node.CoolingUntil {
				node.Status = models.NodeStatusIdle
				node.CoolingReason = ""
				node.CoolingUntil = 0
			}
		}
		m.mu.Unlock()
	}
}

func (m *Manager) taskDispatcher() {
	for task := range m.taskChan {
		go m.executeTask(task)
	}
}

func (m *Manager) executeTask(task *TaskRequest) {
	node := m.waitForIdleNode(task.Ctx)
	if node == nil {
		task.ResponseCh <- &models.ProxyResponse{
			ID:    task.ID,
			Error: "no available nodes within timeout",
		}
		close(task.ResponseCh)
		return
	}

	m.SetNodeStatus(node.ID, models.NodeStatusBusy)
	defer m.SetNodeStatus(node.ID, models.NodeStatusIdle)

	m.resultsMu.Lock()
	m.results[task.ID] = task.ResponseCh
	m.resultsMu.Unlock()

	<-task.Ctx.Done()

	m.resultsMu.Lock()
	delete(m.results, task.ID)
	m.resultsMu.Unlock()
}

func (m *Manager) waitForIdleNode(ctx context.Context) *models.Node {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if node := m.GetIdleNode(); node != nil {
				return node
			}
		}
	}
}

func (m *Manager) SubmitTask(task *TaskRequest) {
	m.taskChan <- task
}

func (m *Manager) Register(nodeID, gatewayURL string) *models.Node {
	m.mu.Lock()
	defer m.mu.Unlock()

	node := &models.Node{
		ID:         nodeID,
		GatewayURL: gatewayURL,
		Status:     models.NodeStatusIdle,
		LastSeen:   time.Now().Unix(),
		TaskCount:  0,
		MaxTasks:   m.maxPerNode,
	}
	m.nodes[nodeID] = node
	return node
}

func (m *Manager) Heartbeat(nodeID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		node.LastSeen = time.Now().Unix()
		if node.Status == models.NodeStatusOffline {
			node.Status = models.NodeStatusIdle
		}
		return true
	}
	return false
}

func (m *Manager) SetNodeCooling(nodeID, reason string, durationSec int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		node.Status = models.NodeStatusCooling
		node.CoolingReason = reason
		node.CoolingUntil = time.Now().Unix() + int64(durationSec)
		return true
	}
	return false
}

func (m *Manager) SetNodeAvailable(nodeID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		node.Status = models.NodeStatusIdle
		node.CoolingReason = ""
		node.CoolingUntil = 0
		return true
	}
	return false
}

func (m *Manager) UpdateNodeBattery(nodeID string, temp float64, level int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		node.BatteryTemp = temp
		node.BatteryLevel = level
		return true
	}
	return false
}

func (m *Manager) GetIdleNode() *models.Node {
	m.mu.RLock()
	defer m.mu.RUnlock()

	now := time.Now().Unix()
	for _, node := range m.nodes {
		if node.Status == models.NodeStatusIdle && now-node.LastSeen < 60 {
			return node
		}
	}
	return nil
}

func (m *Manager) GetAvailableNodeCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	count := 0
	now := time.Now().Unix()
	for _, node := range m.nodes {
		if node.Status == models.NodeStatusIdle && now-node.LastSeen < 60 {
			count++
		}
	}
	return count
}

func (m *Manager) GetCoolingNodeCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	count := 0
	for _, node := range m.nodes {
		if node.Status == models.NodeStatusCooling {
			count++
		}
	}
	return count
}

func (m *Manager) SetNodeStatus(nodeID string, status models.NodeStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		if node.Status != models.NodeStatusCooling || status == models.NodeStatusOffline {
			node.Status = status
		}
		if status == models.NodeStatusBusy {
			node.TaskCount++
		}
	}
}

func (m *Manager) GetAllNodes() []*models.Node {
	m.mu.RLock()
	defer m.mu.RUnlock()

	nodes := make([]*models.Node, 0, len(m.nodes))
	for _, node := range m.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

func (m *Manager) CleanupOfflineNodes() {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().Unix()
	for _, node := range m.nodes {
		if now-node.LastSeen > 120 {
			node.Status = models.NodeStatusOffline
		}
	}
}

func (m *Manager) GetNode(nodeID string) *models.Node {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.nodes[nodeID]
}

func (m *Manager) MarkNodeFailed(nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		node.FailCount++
		if node.FailCount >= 5 {
			node.Status = models.NodeStatusOffline
		}
	}
}

func (m *Manager) ResetNodeFailCount(nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node, exists := m.nodes[nodeID]; exists {
		node.FailCount = 0
	}
}
