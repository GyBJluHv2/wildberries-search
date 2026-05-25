package api

import (
	"testing"

	"github.com/hse-go/wildberries-search-now/internal/stoplist"
	"github.com/hse-go/wildberries-search-now/internal/top"
)

var topSink []top.Item

func BenchmarkGetTopNoAlloc(b *testing.B) {
	cache := top.NewCache()
	cache.Store([]top.Item{
		{Query: "iphone 15", Count: 42},
		{Query: "airpods", Count: 17},
	})
	server := NewServer(cache, stoplist.New())

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		topSink = server.GetTop()
	}
}
