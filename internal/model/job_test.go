package model

import (
	"encoding/json"
	"testing"
)

func TestValidateDefaults(t *testing.T) {
	j := &Job{Type: " echo ", Payload: json.RawMessage(`{"x":1}`)}
	if err := j.Validate(); err != nil {
		t.Fatal(err)
	}
	if j.Type != "echo" || j.Priority != "low" || j.MaxAttempts != 3 {
		t.Fatalf("unexpected defaults: %+v", j)
	}
}
func TestValidateRejectsBadPriority(t *testing.T) {
	j := &Job{Type: "echo", Priority: "urgent"}
	if err := j.Validate(); err == nil {
		t.Fatal("expected invalid priority")
	}
}
func TestValidateRejectsInvalidPayload(t *testing.T) {
	j := &Job{Type: "echo", Payload: json.RawMessage(`{`)}
	if err := j.Validate(); err == nil {
		t.Fatal("expected invalid payload")
	}
}
