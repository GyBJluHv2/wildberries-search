package top

import (
	"context"
	"time"

	"github.com/hse-go/wildberries-search-now/internal/stoplist"
	"github.com/hse-go/wildberries-search-now/internal/storage"
)

type Aggregator struct {
	buckets  *storage.ShardedBuckets
	stopList *stoplist.List
	cache    *Cache
	limit    int
	interval time.Duration
}

func NewAggregator(buckets *storage.ShardedBuckets, stopList *stoplist.List, cache *Cache, limit int) *Aggregator {
	return &Aggregator{
		buckets:  buckets,
		stopList: stopList,
		cache:    cache,
		limit:    limit,
		interval: time.Second,
	}
}

func (a *Aggregator) ComputeOnce(now time.Time) []Item {
	freq := a.buckets.Frequencies(now, a.stopList.Contains)
	items := Build(freq, a.limit)
	a.cache.Store(items)
	return items
}

func (a *Aggregator) Run(ctx context.Context) {
	a.ComputeOnce(time.Now())

	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			a.ComputeOnce(now)
		}
	}
}
