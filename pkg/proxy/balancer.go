// Package proxy implements the TCP reverse proxy logic with load balancing.
package proxy

import (
	"sync/atomic"
)

// Balancer selects a backend from a list of healthy backends.
type Balancer interface {
	Pick(backends []string) string
}

// RoundRobinBalancer implements simple round-robin load balancing.
type RoundRobinBalancer struct {
	counter atomic.Uint64
}

func (b *RoundRobinBalancer) Pick(backends []string) string {
	if len(backends) == 0 {
		return ""
	}
	idx := b.counter.Add(1) - 1
	return backends[idx%uint64(len(backends))]
}

// WeightedRoundRobinBalancer implements weighted round-robin.
type WeightedRoundRobinBalancer struct {
	weights map[string]int
	counter atomic.Uint64
}

// NewWeightedRoundRobin creates a weighted round-robin balancer.
func NewWeightedRoundRobin(weights map[string]int) *WeightedRoundRobinBalancer {
	return &WeightedRoundRobinBalancer{weights: weights}
}

func (b *WeightedRoundRobinBalancer) Pick(backends []string) string {
	if len(backends) == 0 {
		return ""
	}
	// Build a weighted list.
	var expanded []string
	for _, addr := range backends {
		w := b.weights[addr]
		if w <= 0 {
			w = 1
		}
		for i := 0; i < w; i++ {
			expanded = append(expanded, addr)
		}
	}
	if len(expanded) == 0 {
		return backends[0]
	}
	idx := b.counter.Add(1) - 1
	return expanded[idx%uint64(len(expanded))]
}
