package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	RedisAddr, RedisPassword, HTTPAddr, WorkerID, CoordinatorURL string
	RedisDB                                                      int
	PollInterval, HeartbeatInterval, JobTimeout                  time.Duration
	MaxAttempts                                                  int
}

func Load() Config {
	return Config{
		RedisAddr:         env("REDIS_ADDR", "localhost:6379"),
		RedisPassword:     os.Getenv("REDIS_PASSWORD"),
		HTTPAddr:          env("HTTP_ADDR", ":8080"),
		CoordinatorURL:    env("COORDINATOR_URL", "http://localhost:8080"),
		WorkerID:          env("WORKER_ID", ""),
		RedisDB:           envInt("REDIS_DB", 0),
		PollInterval:      envDuration("POLL_INTERVAL", time.Second),
		HeartbeatInterval: envDuration("HEARTBEAT_INTERVAL", 5*time.Second),
		JobTimeout:        envDuration("JOB_TIMEOUT", 30*time.Second),
		MaxAttempts:       envInt("MAX_ATTEMPTS", 3),
	}
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func envInt(k string, d int) int {
	v, e := strconv.Atoi(os.Getenv(k))
	if e != nil {
		return d
	}
	return v
}
func envDuration(k string, d time.Duration) time.Duration {
	v, e := time.ParseDuration(os.Getenv(k))
	if e != nil {
		return d
	}
	return v
}
