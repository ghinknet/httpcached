package cache

import (
	"fmt"
	"testing"
)

func TestAdmissionThreshold(t *testing.T) {
	a := newAdmissionFilter(1000)

	// min_hits == 1: always admit on first sight.
	if !a.admit("k1", 1) {
		t.Error("min_hits=1 should admit immediately")
	}

	// min_hits == 2: cold on first, admitted on second.
	if a.admit("k2", 2) {
		t.Error("first sight should not admit with min_hits=2")
	}
	if !a.admit("k2", 2) {
		t.Error("second sight should admit with min_hits=2")
	}
}

func TestAdmissionBounded(t *testing.T) {
	const max = 100
	a := newAdmissionFilter(max)
	for i := 0; i < 10*max; i++ {
		a.admit(fmt.Sprintf("key-%d", i), 5)
	}
	a.mu.Lock()
	n := a.ll.Len()
	items := len(a.items)
	a.mu.Unlock()
	if n > max || items > max {
		t.Errorf("admission filter exceeded budget: list=%d items=%d max=%d", n, items, max)
	}
}

func TestAdmissionForget(t *testing.T) {
	a := newAdmissionFilter(1000)
	a.admit("k", 3) // count 1
	a.admit("k", 3) // count 2
	a.forget("k")
	// After forget, the counter restarts.
	if a.admit("k", 3) {
		t.Error("after forget, count should restart from 1")
	}
}
