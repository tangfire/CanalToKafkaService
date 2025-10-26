package main

// TableData 数据库表数据 - 通用结构，可以适配不同表
type TableData struct {
	Schema    string                 `json:"schema"`
	Table     string                 `json:"table"`
	EventType string                 `json:"event_type"`
	Timestamp int64                  `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
	Before    map[string]interface{} `json:"before,omitempty"` // 用于UPDATE操作，记录变更前的数据
}
