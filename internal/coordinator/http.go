package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/config"
	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/model"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Service struct {
	store *Store
	rdb   *redis.Client
	cfg   config.Config
	mux   *http.ServeMux
}

func New(rdb *redis.Client, cfg config.Config) *Service {
	s := &Service{store: NewStore(rdb), rdb: rdb, cfg: cfg, mux: http.NewServeMux()}
	s.routes()
	return s
}
func (s *Service) routes() {
	s.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	s.mux.HandleFunc("POST /jobs", s.submit)
	s.mux.HandleFunc("GET /jobs/{id}", s.getJob)
	s.mux.HandleFunc("POST /internal/workers/register", s.register)
	s.mux.HandleFunc("POST /internal/workers/heartbeat", s.heartbeat)
	s.mux.HandleFunc("POST /internal/jobs/claim", s.claim)
	s.mux.HandleFunc("POST /internal/jobs/{id}/complete", s.complete)
	s.mux.HandleFunc("POST /internal/jobs/{id}/fail", s.fail)
}
func (s *Service) Run(ctx context.Context) error {
	if err := s.store.Recover(ctx); err != nil {
		log.Printf("initial recovery: %v", err)
	}
	srv := &http.Server{Addr: s.cfg.HTTPAddr, Handler: logging(s.mux), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}()
	log.Printf("coordinator listening on %s", s.cfg.HTTPAddr)
	err := srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type submitRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       string          `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"idempotency_key"`
}

func (s *Service) submit(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	j := &model.Job{ID: uuid.NewString(), Type: req.Type, Payload: req.Payload, Priority: req.Priority, Status: model.StatusQueued, MaxAttempts: req.MaxAttempts, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	if err := j.Validate(); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.IdempotencyKey != "" {
		id, err := s.store.IdempotentID(r.Context(), req.IdempotencyKey)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		if id != "" {
			existing, err := s.store.Get(r.Context(), id)
			if err == nil {
				writeJSON(w, 200, existing)
				return
			}
		}
	}
	if err := s.store.Create(r.Context(), j, req.IdempotencyKey); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, 201, j)
}
func (s *Service) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, "job not found", 404)
		return
	}
	writeJSON(w, 200, j)
}
func (s *Service) register(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WorkerID string `json:"worker_id"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.WorkerID == "" {
		http.Error(w, "worker_id required", 400)
		return
	}
	_ = s.rdb.HSet(r.Context(), "workers:"+req.WorkerID, "registered_at", time.Now().UTC().Format(time.RFC3339Nano), "last_heartbeat", time.Now().UTC().Format(time.RFC3339Nano)).Err()
	writeJSON(w, 200, map[string]string{"status": "registered"})
}
func (s *Service) heartbeat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WorkerID string `json:"worker_id"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.WorkerID == "" {
		http.Error(w, "worker_id required", 400)
		return
	}
	_ = s.rdb.HSet(r.Context(), "workers:"+req.WorkerID, "last_heartbeat", time.Now().UTC().Format(time.RFC3339Nano)).Err()
	writeJSON(w, 200, map[string]string{"status": "ok"})
}
func (s *Service) claim(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WorkerID string `json:"worker_id"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.WorkerID == "" {
		http.Error(w, "worker_id required", 400)
		return
	}
	j, err := s.store.Claim(r.Context(), req.WorkerID)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	if j == nil {
		w.WriteHeader(204)
		return
	}
	writeJSON(w, 200, j)
}
func (s *Service) complete(w http.ResponseWriter, r *http.Request) {
	j, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, "job not found", 404)
		return
	}
	var req struct {
		WorkerID string          `json:"worker_id"`
		Result   json.RawMessage `json:"result"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.WorkerID == "" {
		http.Error(w, "worker_id required", 400)
		return
	}
	if j.Status != model.StatusRunning || j.WorkerID != req.WorkerID {
		http.Error(w, "job is not owned by this worker", 409)
		return
	}
	if len(req.Result) == 0 {
		req.Result = json.RawMessage(`null`)
	}
	j.Status, j.Result, j.Error = model.StatusSucceeded, req.Result, ""
	_ = s.rdb.Del(r.Context(), "job:lease:"+j.ID).Err()
	if err := s.store.Save(r.Context(), j); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, 200, j)
}
func (s *Service) fail(w http.ResponseWriter, r *http.Request) {
	j, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, "job not found", 404)
		return
	}
	var req struct {
		WorkerID string `json:"worker_id"`
		Error    string `json:"error"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.WorkerID == "" {
		http.Error(w, "worker_id required", 400)
		return
	}
	if j.Status != model.StatusRunning || j.WorkerID != req.WorkerID {
		http.Error(w, "job is not owned by this worker", 409)
		return
	}
	_ = s.rdb.Del(r.Context(), "job:lease:"+j.ID).Err()
	j.Error = req.Error
	if j.Attempts < j.MaxAttempts {
		if err := s.store.Requeue(r.Context(), j, time.Duration(j.Attempts)*time.Second); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
	} else {
		j.Status = model.StatusFailed
		if err := s.store.Save(r.Context(), j); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
	}
	writeJSON(w, 200, j)
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(start))
	})
}
