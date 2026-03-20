// Package health implements backend health checking with TCP probes.
//
// The checker periodically dials each backend. If a backend fails consecutive
// checks, it is marked unhealthy and excluded from load balancing.
package health

import (
	"log"
	"net"
	"sync"
	"time"
)

// Status represents the health status of a backend.
type Status struct {
	Addr       string    `json:"addr"`
	Healthy    bool      `json:"healthy"`
	LastCheck  time.Time `json:"last_check"`
	FailCount  int       `json:"fail_count"`
	SuccCount  int       `json:"succ_count"`
	Latency    string    `json:"latency"`
}

// Checker performs periodic health checks on backends.
type Checker struct {
	mu       sync.RWMutex
	backends map[string]*backendState
	interval time.Duration
	timeout  time.Duration
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

type backendState struct {
	addr      string
	healthy   bool
	failCount int
	succCount int
	lastCheck time.Time
	latency   time.Duration
}

const (
	failThreshold = 3  // consecutive failures to mark unhealthy
	succThreshold = 2  // consecutive successes to mark healthy again
)

// NewChecker creates a health checker.
func NewChecker(interval, timeout time.Duration) *Checker {
	return &Checker{
		backends: make(map[string]*backendState),
		interval: interval,
		timeout:  timeout,
		stopCh:   make(chan struct{}),
	}
}

// AddBackend registers a backend for health checking.
func (c *Checker) AddBackend(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.backends[addr] = &backendState{
		addr:    addr,
		healthy: true, // assume healthy initially
	}
}

// IsHealthy returns whether a backend is considered healthy.
func (c *Checker) IsHealthy(addr string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if bs, ok := c.backends[addr]; ok {
		return bs.healthy
	}
	return false
}

// HealthyBackends returns all currently healthy backend addresses.
func (c *Checker) HealthyBackends() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var result []string
	for _, bs := range c.backends {
		if bs.healthy {
			result = append(result, bs.addr)
		}
	}
	return result
}

// AllStatus returns the status of all backends.
func (c *Checker) AllStatus() []Status {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var result []Status
	for _, bs := range c.backends {
		result = append(result, Status{
			Addr:      bs.addr,
			Healthy:   bs.healthy,
			LastCheck: bs.lastCheck,
			FailCount: bs.failCount,
			SuccCount: bs.succCount,
			Latency:   bs.latency.String(),
		})
	}
	return result
}

// Start begins periodic health checks in a background goroutine.
func (c *Checker) Start() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		// Run an initial check immediately.
		c.checkAll()
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.checkAll()
			case <-c.stopCh:
				return
			}
		}
	}()
	log.Printf("[health] started checker, interval=%s timeout=%s", c.interval, c.timeout)
}

// Stop halts the health checker.
func (c *Checker) Stop() {
	close(c.stopCh)
	c.wg.Wait()
	log.Println("[health] checker stopped")
}

func (c *Checker) checkAll() {
	c.mu.RLock()
	addrs := make([]string, 0, len(c.backends))
	for addr := range c.backends {
		addrs = append(addrs, addr)
	}
	c.mu.RUnlock()

	for _, addr := range addrs {
		c.checkOne(addr)
	}
}

func (c *Checker) checkOne(addr string) {
	start := time.Now()
	conn, err := net.DialTimeout("tcp", addr, c.timeout)
	latency := time.Since(start)

	c.mu.Lock()
	defer c.mu.Unlock()

	bs, ok := c.backends[addr]
	if !ok {
		return
	}
	bs.lastCheck = time.Now()
	bs.latency = latency

	if err != nil {
		bs.failCount++
		bs.succCount = 0
		if bs.failCount >= failThreshold && bs.healthy {
			bs.healthy = false
			log.Printf("[health] backend %s marked UNHEALTHY (fail_count=%d, err=%v)", addr, bs.failCount, err)
		}
	} else {
		conn.Close()
		bs.succCount++
		bs.failCount = 0
		if bs.succCount >= succThreshold && !bs.healthy {
			bs.healthy = true
			log.Printf("[health] backend %s marked HEALTHY", addr)
		}
	}
}
