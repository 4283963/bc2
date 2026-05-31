package models

type NodeStatus string

const (
	NodeStatusIdle    NodeStatus = "idle"
	NodeStatusBusy    NodeStatus = "busy"
	NodeStatusOffline NodeStatus = "offline"
	NodeStatusCooling NodeStatus = "cooling"
)

type Node struct {
	ID              string     `json:"id"`
	IP              string     `json:"ip"`
	GatewayURL      string     `json:"gateway_url"`
	Status          NodeStatus `json:"status"`
	LastSeen        int64      `json:"last_seen"`
	TaskCount       int        `json:"task_count"`
	MaxTasks        int        `json:"max_tasks"`
	FailCount       int        `json:"fail_count"`
	CoolingReason   string     `json:"cooling_reason,omitempty"`
	CoolingUntil    int64      `json:"cooling_until,omitempty"`
	BatteryTemp     float64    `json:"battery_temp,omitempty"`
	BatteryLevel    int        `json:"battery_level,omitempty"`
}

type ProxyRequest struct {
	ID        string            `json:"id"`
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers"`
	Body      string            `json:"body"`
	RefreshIP bool              `json:"refresh_ip"`
}

type ProxyResponse struct {
	ID         string            `json:"id"`
	StatusCode int               `json:"status_code"`
	Headers    map[string]string `json:"headers"`
	Body       string            `json:"body"`
	NodeID     string            `json:"node_id"`
	Error      string            `json:"error,omitempty"`
}

type RegisterNodeRequest struct {
	NodeID     string `json:"node_id"`
	GatewayURL string `json:"gateway_url"`
}

type NodeStatusUpdate struct {
	NodeID     string  `json:"node_id"`
	ClientID   string  `json:"client_id"`
	Status     string  `json:"status"`
	Reason     string  `json:"reason,omitempty"`
	Duration   int     `json:"duration,omitempty"`
	BatteryTemp float64 `json:"battery_temp,omitempty"`
	BatteryLevel int   `json:"battery_level,omitempty"`
}
