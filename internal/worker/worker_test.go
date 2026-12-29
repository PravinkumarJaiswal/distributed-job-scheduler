package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/model"
)

func TestEchoHandler(t *testing.T) {
	j := &model.Job{Type: "echo", Payload: json.RawMessage(`{"message":"hello"}`)}
	got, err := handle(context.Background(), j)
	if err != nil {
		t.Fatal(err)
	}
	m := got.(map[string]any)
	if m["message"] != "hello" {
		t.Fatalf("unexpected result: %#v", got)
	}
}
func TestSleepHandler(t *testing.T) {
	j := &model.Job{Type: "sleep", Payload: json.RawMessage(`{"duration_ms":1}`)}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := handle(ctx, j); err != nil {
		t.Fatal(err)
	}
}
func TestSleepHonorsCancellation(t *testing.T) {
	j := &model.Job{Type: "sleep", Payload: json.RawMessage(`{"duration_ms":1000}`)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := handle(ctx, j); err == nil {
		t.Fatal("expected cancellation")
	}
}
