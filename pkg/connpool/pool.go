// Package connpool implements a high-performance connection pool for backend servers.
//
// Design:
//   - Each backend address has its own pool (sharded by address → no global lock).
//   - Idle connections are stored in a channel-based ring buffer for O(1) get/put.
//   - Connections have an idle timeout; stale connections are lazily evicted on Get.
//   - The pool tracks open connection counts to enforce limits.
package connpool

import (
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrPoolClosed    = errors.New("connection pool is closed")
	ErrPoolExhausted = errors.New("connection pool exhausted (max open reached)")
)

// Options configures a connection pool for one backend.
type Options struct {
	Addr        string
	MaxIdle     int
	MaxOpen     int
	IdleTimeout time.Duration
	DialTimeout time.Duration
}

// Pool manages connections to a single backend address.
type Pool struct {
	opts    Options
	idle    chan *idleConn
	mu      sync.Mutex
	open    int
	closed  atomic.Bool
	stats   PoolStats
}

type idleConn struct {
	conn    net.Conn
	putTime time.Time
}

// PoolStats tracks pool usage metrics.
type PoolStats struct {
	Hits       atomic.Int64 // reused an idle connection
	Misses     atomic.Int64 // dialed a new connection
	Timeouts   atomic.Int64 // idle connections evicted
	TotalOpen  atomic.Int64
	TotalClose atomic.Int64
}

// Stats returns a snapshot of pool statistics.
type StatsSnapshot struct {
	Addr       string `json:"addr"`
	Open       int    `json:"open"`
	Idle       int    `json:"idle"`
	Hits       int64  `json:"hits"`
	Misses     int64  `json:"misses"`
	Timeouts   int64  `json:"timeouts"`
	TotalOpen  int64  `json:"total_open"`
	TotalClose int64  `json:"total_close"`
}

// NewPool creates a pool for the given backend.
func NewPool(opts Options) *Pool {
	if opts.MaxIdle <= 0 {
		opts.MaxIdle = 16
	}
	if opts.MaxOpen <= 0 {
		opts.MaxOpen = 64
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 3 * time.Second
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = 90 * time.Second
	}
	return &Pool{
		opts: opts,
		idle: make(chan *idleConn, opts.MaxIdle),
	}
}

// Get retrieves a connection from the pool or dials a new one.
func (p *Pool) Get() (net.Conn, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	// Try to get an idle connection (non-blocking).
	for {
		select {
		case ic := <-p.idle:
			// Check if connection is stale.
			if p.opts.IdleTimeout > 0 && time.Since(ic.putTime) > p.opts.IdleTimeout {
				p.stats.Timeouts.Add(1)
				ic.conn.Close()
				p.mu.Lock()
				p.open--
				p.mu.Unlock()
				p.stats.TotalClose.Add(1)
				continue // try next idle connection
			}
			p.stats.Hits.Add(1)
			return ic.conn, nil
		default:
			// No idle connection available, dial a new one.
			return p.dial()
		}
	}
}

// Put returns a connection to the pool. If the pool is full, the connection is closed.
func (p *Pool) Put(conn net.Conn) {
	if p.closed.Load() {
		conn.Close()
		p.mu.Lock()
		p.open--
		p.mu.Unlock()
		p.stats.TotalClose.Add(1)
		return
	}

	ic := &idleConn{conn: conn, putTime: time.Now()}
	select {
	case p.idle <- ic:
		// Returned to pool.
	default:
		// Pool is full, close the connection.
		conn.Close()
		p.mu.Lock()
		p.open--
		p.mu.Unlock()
		p.stats.TotalClose.Add(1)
	}
}

// Close marks a connection as bad and closes it without returning to pool.
func (p *Pool) Close(conn net.Conn) {
	conn.Close()
	p.mu.Lock()
	p.open--
	p.mu.Unlock()
	p.stats.TotalClose.Add(1)
}

// Shutdown closes all idle connections and marks the pool as closed.
func (p *Pool) Shutdown() {
	p.closed.Store(true)
	close(p.idle)
	for ic := range p.idle {
		ic.conn.Close()
		p.mu.Lock()
		p.open--
		p.mu.Unlock()
		p.stats.TotalClose.Add(1)
	}
}

// Stats returns a snapshot of pool metrics.
func (p *Pool) Stats() StatsSnapshot {
	p.mu.Lock()
	openCount := p.open
	p.mu.Unlock()
	return StatsSnapshot{
		Addr:       p.opts.Addr,
		Open:       openCount,
		Idle:       len(p.idle),
		Hits:       p.stats.Hits.Load(),
		Misses:     p.stats.Misses.Load(),
		Timeouts:   p.stats.Timeouts.Load(),
		TotalOpen:  p.stats.TotalOpen.Load(),
		TotalClose: p.stats.TotalClose.Load(),
	}
}

func (p *Pool) dial() (net.Conn, error) {
	p.mu.Lock()
	if p.open >= p.opts.MaxOpen {
		p.mu.Unlock()
		return nil, ErrPoolExhausted
	}
	p.open++
	p.mu.Unlock()

	p.stats.Misses.Add(1)
	p.stats.TotalOpen.Add(1)

	conn, err := net.DialTimeout("tcp", p.opts.Addr, p.opts.DialTimeout)
	if err != nil {
		p.mu.Lock()
		p.open--
		p.mu.Unlock()
		return nil, fmt.Errorf("dial %s: %w", p.opts.Addr, err)
	}
	return conn, nil
}

// Manager manages pools for multiple backend addresses.
type Manager struct {
	mu    sync.RWMutex
	pools map[string]*Pool
	opts  func(addr string) Options
}

// NewManager creates a pool manager.
func NewManager(optsFn func(addr string) Options) *Manager {
	return &Manager{
		pools: make(map[string]*Pool),
		opts:  optsFn,
	}
}

// GetPool returns (or creates) the pool for the given backend address.
func (m *Manager) GetPool(addr string) *Pool {
	m.mu.RLock()
	pool, ok := m.pools[addr]
	m.mu.RUnlock()
	if ok {
		return pool
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	// Double-check after acquiring write lock.
	if pool, ok = m.pools[addr]; ok {
		return pool
	}
	pool = NewPool(m.opts(addr))
	m.pools[addr] = pool
	log.Printf("[connpool] created pool for %s", addr)
	return pool
}

// Shutdown closes all pools.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for addr, pool := range m.pools {
		pool.Shutdown()
		log.Printf("[connpool] closed pool for %s", addr)
	}
}

// AllStats returns stats for all pools.
func (m *Manager) AllStats() []StatsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	stats := make([]StatsSnapshot, 0, len(m.pools))
	for _, pool := range m.pools {
		stats = append(stats, pool.Stats())
	}
	return stats
}
