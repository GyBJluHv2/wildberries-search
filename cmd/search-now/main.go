package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/hse-go/wildberries-search-now/internal/api"
	stream "github.com/hse-go/wildberries-search-now/internal/kafka"
	"github.com/hse-go/wildberries-search-now/internal/ratelimit"
	"github.com/hse-go/wildberries-search-now/internal/stoplist"
	"github.com/hse-go/wildberries-search-now/internal/storage"
	"github.com/hse-go/wildberries-search-now/internal/top"
)

func main() {
	cfg := readConfig()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	buckets := storage.NewShardedBuckets(cfg.shards, cfg.windowSeconds)
	stopList := stoplist.New()
	limiter := ratelimit.New(cfg.shards, cfg.dedupWindow)
	cache := top.NewCache()

	aggregator := top.NewAggregator(buckets, stopList, cache, cfg.topN)
	go aggregator.Run(ctx)

	consumer := stream.NewConsumer(cfg.brokers, cfg.topic, cfg.groupID, buckets, stopList, limiter)
	go consumer.Run(ctx)

	httpServer := &http.Server{
		Addr:              cfg.httpAddr,
		Handler:           api.NewServer(cache, stopList).Handler(),
		ReadHeaderTimeout: 2 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	log.Printf("search-now listening on %s, topic=%s, topN=%d", cfg.httpAddr, cfg.topic, cfg.topN)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server failed: %v", err)
	}
}

type config struct {
	httpAddr      string
	brokers       []string
	topic         string
	groupID       string
	topN          int
	shards        int
	windowSeconds int
	dedupWindow   time.Duration
}

func readConfig() config {
	return config{
		httpAddr:      envString("HTTP_ADDR", ":8080"),
		brokers:       envCSV("KAFKA_BROKERS", "localhost:9092"),
		topic:         envString("KAFKA_TOPIC", "search-events"),
		groupID:       envString("KAFKA_GROUP", "search-now"),
		topN:          envInt("TOP_N", 10),
		shards:        envInt("SHARDS", 256),
		windowSeconds: envInt("WINDOW_SECONDS", 300),
		dedupWindow:   envDuration("DEDUP_WINDOW", 2*time.Second),
	}
}

func envString(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envCSV(key, fallback string) []string {
	raw := envString(key, fallback)
	parts := strings.Split(raw, ",")
	out := parts[:0]
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		log.Printf("invalid %s=%q, using %d", key, raw, fallback)
		return fallback
	}
	return value
}

func envDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		log.Printf("invalid %s=%q, using %s", key, raw, fallback)
		return fallback
	}
	return value
}
