package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/model"
	"github.com/redis/go-redis/v9"
)

type Store struct{ rdb *redis.Client }

func NewStore(rdb *redis.Client) *Store { return &Store{rdb: rdb} }

func (s *Store) Create(ctx context.Context, j *model.Job, idem string) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	pipe := s.rdb.TxPipeline()
	pipe.Set(ctx, "job:"+j.ID, data, 0)
	pipe.ZAdd(ctx, model.QueueKey(j.Priority), redis.Z{Score: float64(j.CreatedAt.UnixNano()), Member: j.ID})
	if idem != "" {
		pipe.Set(ctx, "idempotency:"+idem, j.ID, 24*time.Hour)
	}
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Store) Get(ctx context.Context, id string) (*model.Job, error) {
	raw, err := s.rdb.Get(ctx, "job:"+id).Bytes()
	if err != nil {
		return nil, err
	}
	var j model.Job
	if err := json.Unmarshal(raw, &j); err != nil {
		return nil, err
	}
	return &j, nil
}

func (s *Store) Save(ctx context.Context, j *model.Job) error {
	j.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, "job:"+j.ID, raw, 0).Err()
}

func (s *Store) IdempotentID(ctx context.Context, key string) (string, error) {
	id, err := s.rdb.Get(ctx, "idempotency:"+key).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return id, err
}

func (s *Store) Claim(ctx context.Context, workerID string) (*model.Job, error) {
	// Select the highest available priority and atomically move it out of the queue.
	script := redis.NewScript(`
for _, key in ipairs(KEYS) do
  local candidates = redis.call('ZRANGEBYSCORE', key, '-inf', ARGV[3], 'LIMIT', 0, 1)
  if #candidates > 0 then
    local id = candidates[1]
    if redis.call('ZREM', key, id) == 1 then
      redis.call('SET', 'job:lease:' .. id, ARGV[1], 'EX', ARGV[2])
      return id
    end
  end
end
return nil
`)
	id, err := script.Run(ctx, s.rdb, []string{
		model.QueueKey("high"), model.QueueKey("normal"), model.QueueKey("low"),
	}, workerID, 60, time.Now().UnixNano()).Text()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	j.Status, j.WorkerID, j.Attempts = model.StatusRunning, workerID, j.Attempts+1
	j.StartedAt = &now
	if err := s.Save(ctx, j); err != nil {
		return nil, err
	}
	return j, nil
}

func (s *Store) Requeue(ctx context.Context, j *model.Job, delay time.Duration) error {
	j.Status, j.WorkerID = model.StatusQueued, ""
	j.Error = fmt.Sprintf("retry scheduled after: %s", j.Error)
	if err := s.Save(ctx, j); err != nil {
		return err
	}
	return s.rdb.ZAdd(ctx, model.QueueKey(j.Priority), redis.Z{
		Score: float64(time.Now().Add(delay).UnixNano()), Member: j.ID,
	}).Err()
}

func (s *Store) Recover(ctx context.Context) error {
	// Recover jobs marked running whose worker lease has expired.
	iter := s.rdb.Scan(ctx, 0, "job:*", 200).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		if len(key) > 5 && key[:5] == "job: " {
			continue
		}
		if len(key) < 5 || key[:4] != "job:" || len(key) > 10 && key[:10] == "job:lease:" {
			continue
		}
		id := key[4:]
		j, err := s.Get(ctx, id)
		if err != nil || j.Status != model.StatusRunning {
			continue
		}
		lease, err := s.rdb.Exists(ctx, "job:lease:"+id).Result()
		if err != nil {
			return err
		}
		if lease == 0 {
			j.Error = "worker lease expired; recovering interrupted job"
			if j.Attempts >= j.MaxAttempts {
				j.Status = model.StatusFailed
				if err := s.Save(ctx, j); err != nil {
					return err
				}
			} else if err := s.Requeue(ctx, j, 0); err != nil {
				return err
			}
		}
	}
	return iter.Err()
}
