package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/config"
	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/coordinator"
	"github.com/PravinkumarJaiswal/distributed-job-scheduler/internal/worker"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: scheduler coordinator|worker")
	}
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr, Password: cfg.RedisPassword, DB: cfg.RedisDB,
	})
	defer rdb.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		log.Fatalf("connect to Redis at %s: %v", cfg.RedisAddr, err)
	}

	switch os.Args[1] {
	case "coordinator":
		svc := coordinator.New(rdb, cfg)
		if err := svc.Run(ctx); err != nil {
			log.Fatal(err)
		}
	case "worker":
		w := worker.New(rdb, cfg)
		if err := w.Run(ctx); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatalf("unknown mode %q; use coordinator or worker", os.Args[1])
	}
}
