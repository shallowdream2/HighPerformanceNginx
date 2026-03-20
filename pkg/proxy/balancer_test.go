package proxy

import (
	"testing"
)

func TestRoundRobinBalancer(t *testing.T) {
	b := &RoundRobinBalancer{}
	backends := []string{"a", "b", "c"}

	results := make(map[string]int)
	for i := 0; i < 9; i++ {
		pick := b.Pick(backends)
		results[pick]++
	}

	for _, addr := range backends {
		if results[addr] != 3 {
			t.Errorf("expected 3 picks for %s, got %d", addr, results[addr])
		}
	}
}

func TestRoundRobinEmpty(t *testing.T) {
	b := &RoundRobinBalancer{}
	if pick := b.Pick(nil); pick != "" {
		t.Errorf("expected empty, got %s", pick)
	}
}

func TestWeightedRoundRobin(t *testing.T) {
	b := NewWeightedRoundRobin(map[string]int{
		"a": 3,
		"b": 1,
	})
	backends := []string{"a", "b"}

	results := make(map[string]int)
	for i := 0; i < 40; i++ {
		pick := b.Pick(backends)
		results[pick]++
	}

	// With weights 3:1, 'a' should get ~3x the traffic of 'b'.
	ratio := float64(results["a"]) / float64(results["b"])
	if ratio < 2.0 || ratio > 4.0 {
		t.Errorf("expected ratio ~3.0, got %.2f (a=%d, b=%d)", ratio, results["a"], results["b"])
	}
}
