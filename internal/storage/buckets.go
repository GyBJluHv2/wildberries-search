package storage

import (
	"sync"
	"time"
)

type bucket struct {
	second int64
	counts map[string]uint64
}

type shard struct {
	mu      sync.Mutex
	buckets []bucket
}

type ShardedBuckets struct {
	windowSeconds int64
	shards        []shard
}

func NewShardedBuckets(shardCount, windowSeconds int) *ShardedBuckets {
	if shardCount <= 0 {
		shardCount = 1
	}
	if windowSeconds <= 0 {
		windowSeconds = 300
	}

	s := &ShardedBuckets{
		windowSeconds: int64(windowSeconds),
		shards:        make([]shard, shardCount),
	}
	for i := range s.shards {
		s.shards[i].buckets = make([]bucket, windowSeconds)
		for j := range s.shards[i].buckets {
			s.shards[i].buckets[j].second = -1
			s.shards[i].buckets[j].counts = make(map[string]uint64)
		}
	}
	return s
}

func (s *ShardedBuckets) Add(query string, at time.Time) {
	if query == "" {
		return
	}

	sec := at.Unix()
	sh := &s.shards[hashString(query)%uint64(len(s.shards))]
	idx := int(mod(sec, s.windowSeconds))

	sh.mu.Lock()
	defer sh.mu.Unlock()

	b := &sh.buckets[idx]
	if b.second != sec {
		b.second = sec
		clear(b.counts)
	}
	b.counts[query]++
}

func (s *ShardedBuckets) Frequencies(now time.Time, skip func(string) bool) map[string]uint64 {
	to := now.Unix()
	from := to - s.windowSeconds + 1
	freq := make(map[string]uint64)

	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for j := range sh.buckets {
			b := &sh.buckets[j]
			if b.second < from || b.second > to {
				continue
			}
			for query, count := range b.counts {
				if skip != nil && skip(query) {
					continue
				}
				freq[query] += count
			}
		}
		sh.mu.Unlock()
	}
	return freq
}

func (s *ShardedBuckets) WindowSeconds() int {
	return int(s.windowSeconds)
}

func hashString(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func mod(a, b int64) int64 {
	m := a % b
	if m < 0 {
		return m + b
	}
	return m
}
