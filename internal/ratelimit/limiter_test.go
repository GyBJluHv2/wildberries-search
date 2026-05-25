package ratelimit

import (
	"testing"
	"time"
)

func TestLimiterDropsDuplicateWithinWindow(t *testing.T) {
	limiter := New(4, 2*time.Second)
	now := time.Unix(1_000, 0)

	if !limiter.Allow("u1", "iphone", now) {
		t.Fatal("first event must pass")
	}
	if limiter.Allow("u1", "iphone", now.Add(time.Second)) {
		t.Fatal("duplicate inside window must be dropped")
	}
	if !limiter.Allow("u1", "iphone", now.Add(3*time.Second)) {
		t.Fatal("event after window must pass")
	}
	if !limiter.Allow("u2", "iphone", now.Add(time.Second)) {
		t.Fatal("another actor must pass")
	}
}

func TestLimiterRequiresActor(t *testing.T) {
	limiter := New(1, time.Second)
	if limiter.Allow("", "iphone", time.Unix(1_000, 0)) {
		t.Fatal("event without user_id or ip_address must be dropped")
	}
}
