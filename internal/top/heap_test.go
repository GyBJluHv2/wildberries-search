package top

import (
	"reflect"
	"testing"
)

func TestBuildTopUsesMinHeapAndStableTieBreak(t *testing.T) {
	freq := map[string]uint64{
		"charger":  2,
		"case":     3,
		"iphone":   3,
		"keyboard": 1,
	}

	got := Build(freq, 2)
	want := []Item{
		{Query: "case", Count: 3},
		{Query: "iphone", Count: 3},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("top mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildTopLimit(t *testing.T) {
	got := Build(map[string]uint64{"a": 1}, 0)
	if len(got) != 0 {
		t.Fatalf("expected empty top, got %#v", got)
	}
}
