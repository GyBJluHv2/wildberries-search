package ratelimit

import (
	"sync"
	"time"
)

type key struct {
	actor string
	query string
}

type shard struct {
	mu        sync.Mutex
	seen      map[key]int64
	nextSweep int64
}

type Limiter struct {
	window time.Duration
	shards []shard
}

func New(shardCount int, window time.Duration) *Limiter {
	if shardCount <= 0 {
		shardCount = 1
	}
	l := &Limiter{
		window: window,
		shards: make([]shard, shardCount),
	}
	for i := range l.shards {
		l.shards[i].seen = make(map[key]int64)
	}
	return l
}

func (l *Limiter) Allow(actor, query string, now time.Time) bool {
	if actor == "" || query == "" || l.window <= 0 {
		return actor != "" && query != ""
	}

	k := key{actor: actor, query: query}
	nowNS := now.UnixNano()
	expiresAt := now.Add(l.window).UnixNano()

	s := &l.shards[hashPair(actor, query)%uint64(len(l.shards))]
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.nextSweep == 0 {
		s.nextSweep = expiresAt
	}
	if nowNS >= s.nextSweep {
		for k, exp := range s.seen {
			if exp <= nowNS {
				delete(s.seen, k)
			}
		}
		s.nextSweep = expiresAt
	}

	if exp, ok := s.seen[k]; ok && exp > nowNS {
		return false
	}
	s.seen[k] = expiresAt
	return true
}

func hashPair(a, b string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(a); i++ {
		h ^= uint64(a[i])
		h *= prime64
	}
	h ^= 0
	h *= prime64
	for i := 0; i < len(b); i++ {
		h ^= uint64(b[i])
		h *= prime64
	}
	return h
}
