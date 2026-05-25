package storage

import (
	"reflect"
	"testing"
	"time"
)

var addSink map[string]uint64

func TestShardedBucketsKeepsOnlyWindow(t *testing.T) {
	buckets := NewShardedBuckets(4, 5)
	now := time.Unix(1_000, 0)

	buckets.Add("iphone", now.Add(-4*time.Second))
	buckets.Add("iphone", now.Add(-3*time.Second))
	buckets.Add("case", now)
	buckets.Add("expired", now.Add(-5*time.Second))

	got := buckets.Frequencies(now, nil)
	want := map[string]uint64{
		"iphone": 2,
		"case":   1,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("frequencies mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestShardedBucketsReusesBucketSlot(t *testing.T) {
	buckets := NewShardedBuckets(1, 3)
	t0 := time.Unix(100, 0)

	buckets.Add("old", t0)
	buckets.Add("new", t0.Add(3*time.Second))

	got := buckets.Frequencies(t0.Add(3*time.Second), nil)
	want := map[string]uint64{"new": 1}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("frequencies mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestShardedBucketsSkip(t *testing.T) {
	buckets := NewShardedBuckets(2, 5)
	now := time.Unix(1_000, 0)

	buckets.Add("iphone", now)
	buckets.Add("blocked", now)

	got := buckets.Frequencies(now, func(q string) bool { return q == "blocked" })
	want := map[string]uint64{"iphone": 1}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("frequencies mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func BenchmarkAddExistingQuery(b *testing.B) {
	buckets := NewShardedBuckets(256, 300)
	now := time.Unix(1_000, 0)
	buckets.Add("iphone 15", now)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buckets.Add("iphone 15", now)
	}
	b.StopTimer()
	addSink = buckets.Frequencies(now, nil)
}
