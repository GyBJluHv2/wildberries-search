package kafka

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/hse-go/wildberries-search-now/internal/normalize"
	"github.com/hse-go/wildberries-search-now/internal/ratelimit"
	"github.com/hse-go/wildberries-search-now/internal/stoplist"
	"github.com/hse-go/wildberries-search-now/internal/storage"
)

type SearchEvent struct {
	Query     string    `json:"query"`
	UserID    string    `json:"user_id,omitempty"`
	IPAddress string    `json:"ip_address,omitempty"`
	EventTS   time.Time `json:"event_ts,omitempty"`
}

type Consumer struct {
	reader  *kafka.Reader
	buckets *storage.ShardedBuckets
	stop    *stoplist.List
	limiter *ratelimit.Limiter
	now     func() time.Time
}

func NewConsumer(brokers []string, topic, groupID string, buckets *storage.ShardedBuckets, stop *stoplist.List, limiter *ratelimit.Limiter) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: time.Second,
		}),
		buckets: buckets,
		stop:    stop,
		limiter: limiter,
		now:     time.Now,
	}
}

func (c *Consumer) Run(ctx context.Context) {
	defer c.reader.Close()

	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("kafka read failed: %v", err)
			time.Sleep(time.Second)
			continue
		}

		c.Accept(msg.Value)
	}
}

func (c *Consumer) Accept(value []byte) bool {
	var event SearchEvent
	if err := json.Unmarshal(value, &event); err != nil {
		return false
	}

	now := c.now()
	query := normalize.Query(event.Query)
	if query == "" || c.stop.Contains(query) {
		return false
	}

	actor := strings.TrimSpace(event.UserID)
	if actor == "" {
		actor = strings.TrimSpace(event.IPAddress)
	}

	at := event.EventTS
	if at.IsZero() {
		at = now
	}
	if at.Before(now.Add(-time.Duration(c.buckets.WindowSeconds()-1)*time.Second)) || at.After(now.Add(5*time.Second)) {
		return false
	}

	if !c.limiter.Allow(actor, query, now) {
		return false
	}

	c.buckets.Add(query, at)
	return true
}
