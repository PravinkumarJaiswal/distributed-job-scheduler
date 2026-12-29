package model

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
)

type Job struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Priority    string          `json:"priority"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	WorkerID    string          `json:"worker_id,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
}

func (j *Job) Validate() error {
	j.Type = strings.TrimSpace(j.Type)
	if j.Type == "" {
		return errors.New("type is required")
	}
	if len(j.Payload) == 0 {
		j.Payload = json.RawMessage(`{}`)
	}
	if !json.Valid(j.Payload) {
		return errors.New("payload must be valid JSON")
	}
	switch j.Priority {
	case "", "low":
		j.Priority = "low"
	case "normal", "high":
	default:
		return errors.New("priority must be low, normal, or high")
	}
	if j.MaxAttempts <= 0 {
		j.MaxAttempts = 3
	}
	return nil
}

func QueueKey(priority string) string { return "jobs:queue:" + priority }
