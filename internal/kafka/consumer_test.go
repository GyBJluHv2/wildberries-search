package kafka

import (
	"testing"
	"time"

	"github.com/hse-go/wildberries-search-now/internal/ratelimit"
	"github.com/hse-go/wildberries-search-now/internal/stoplist"
	"github.com/hse-go/wildberries-search-now/internal/storage"
)

func TestConsumerAcceptAppliesAntifraud(t *testing.T) {
	now := time.Unix(1_000, 0)
	buckets := storage.NewShardedBuckets(4, 300)
	consumer := &Consumer{
		buckets: buckets,
		stop:    stoplist.New(),
		limiter: ratelimit.New(4, 2*time.Second),
		now:     func() time.Time { return now },
	}

	payload := []byte(`{"query":"IPhone  15","user_id":"u1","event_ts":"1970-01-01T00:16:40Z"}`)
	if !consumer.Accept(payload) {
		t.Fatal("first event must be accepted")
	}
	if consumer.Accept(payload) {
		t.Fatal("duplicate event from same user must be dropped")
	}

	got := buckets.Frequencies(now, nil)
	if got["iphone 15"] != 1 {
		t.Fatalf("expected one accepted event, got %#v", got)
	}
}

func TestConsumerRejectsExpiredEventTime(t *testing.T) {
	now := time.Unix(1_000, 0)
	consumer := &Consumer{
		buckets: storage.NewShardedBuckets(4, 300),
		stop:    stoplist.New(),
		limiter: ratelimit.New(4, time.Second),
		now:     func() time.Time { return now },
	}

	if consumer.Accept([]byte(`{"query":"iphone","user_id":"u1","event_ts":"1970-01-01T00:11:39Z"}`)) {
		t.Fatal("event older than the five-minute window must be rejected")
	}
}
