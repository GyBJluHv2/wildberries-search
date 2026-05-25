package stoplist

import "testing"

func TestListCopyOnWrite(t *testing.T) {
	list := New(" Adult  Goods ")
	if !list.Contains("adult goods") {
		t.Fatal("expected normalized word to be blocked")
	}

	snapshot := list.Snapshot()
	list.Add("parser")
	if !list.Contains("parser") {
		t.Fatal("expected added word to be blocked")
	}
	if snapshot["parser"] {
		t.Fatal("snapshot must not be mutated by later updates")
	}

	list.Remove("ADULT   GOODS")
	if list.Contains("adult goods") {
		t.Fatal("expected removed word to be allowed")
	}
}
