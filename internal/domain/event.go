package domain

import (
	"encoding/json"
	"time"
)

type Status string

const (
	StatusPending Status = "pending"
	StatusSent    Status = "sent"
	StatusFailed  Status = "failed"
)

type EventType string

const (
	EventCreated EventType = "created"
	EventPaid    EventType = "paid"
	EventShipped EventType = "shipped"
)

type Event struct {
	EventID       string          `json:"event_id"`
	UserID        string          `json:"user_id"`
	OrderID       string          `json:"order_id"`
	EventType     EventType       `json:"event_type"`
	Payload       json.RawMessage `json:"payload" swaggertype:"object"`
	Status        Status          `json:"status"`
	RetryCount    int             `json:"retry_count"`
	ErrorMessage  string          `json:"error_message,omitempty"`
	CorrelationID string          `json:"correlation_id"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}
