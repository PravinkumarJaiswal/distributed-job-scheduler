package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/config"
	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/model"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Runtime struct {
	rdb         *redis.Client
	cfg         config.Config
	id, baseURL string
	client      *http.Client
}

func New(rdb *redis.Client, cfg config.Config) *Runtime {
	id := cfg.WorkerID
	if id == "" {
		id = "worker-" + uuid.NewString()
	}
	return &Runtime{rdb: rdb, cfg: cfg, id: id, baseURL: cfg.CoordinatorURL, client: &http.Client{Timeout: cfg.JobTimeout + 5*time.Second}}
}
func (w *Runtime) Run(ctx context.Context) error {
	if err := w.post(ctx, "/internal/workers/register", map[string]string{"worker_id": w.id}, nil); err != nil {
		return err
	}
	go w.heartbeatLoop(ctx)
	log.Printf("worker %s started", w.id)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			var job model.Job
			err := w.post(ctx, "/internal/jobs/claim", map[string]string{"worker_id": w.id}, &job)
			if err == errNoJob {
				continue
			}
			if err != nil {
				log.Printf("claim: %v", err)
				continue
			}
			w.execute(ctx, &job)
		}
	}
}

var errNoJob = fmt.Errorf("no job")

func (w *Runtime) execute(parent context.Context, j *model.Job) {
	ctx, cancel := context.WithTimeout(parent, w.cfg.JobTimeout)
	defer cancel()
	result, err := handle(ctx, j)
	if err != nil {
		_ = w.post(parent, "/internal/jobs/"+j.ID+"/fail", map[string]string{"worker_id": w.id, "error": err.Error()}, nil)
		log.Printf("job %s failed: %v", j.ID, err)
		return
	}
	body := map[string]any{"worker_id": w.id, "result": result}
	if err := w.post(parent, "/internal/jobs/"+j.ID+"/complete", body, nil); err != nil {
		log.Printf("complete job %s: %v", j.ID, err)
	}
}
func handle(ctx context.Context, j *model.Job) (any, error) {
	switch j.Type {
	case "echo":
		var v any
		if err := json.Unmarshal(j.Payload, &v); err != nil {
			return nil, err
		}
		return v, nil
	case "sleep":
		var req struct {
			DurationMS int `json:"duration_ms"`
		}
		if err := json.Unmarshal(j.Payload, &req); err != nil {
			return nil, err
		}
		if req.DurationMS < 0 || req.DurationMS > 300000 {
			return nil, fmt.Errorf("duration_ms must be between 0 and 300000")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(req.DurationMS) * time.Millisecond):
			return map[string]any{"slept_ms": req.DurationMS}, nil
		}
	default:
		return nil, fmt.Errorf("unsupported job type: %s", j.Type)
	}
}
func (w *Runtime) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(w.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := w.post(ctx, "/internal/workers/heartbeat", map[string]string{"worker_id": w.id}, nil); err != nil {
				log.Printf("heartbeat: %v", err)
			}
		}
	}
}
func (w *Runtime) post(ctx context.Context, path string, payload any, out any) error {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.baseURL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return errNoJob
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("coordinator returned %d: %s", resp.StatusCode, msg)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
