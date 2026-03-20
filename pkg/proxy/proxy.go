package proxy

import (
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shallowdream2/HighPerformanceNginx/pkg/connpool"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/health"
)

// Metrics tracks proxy-wide metrics.
type Metrics struct {
	ActiveConns   atomic.Int64
	TotalConns    atomic.Int64
	TotalBytes    atomic.Int64
	FailedConns   atomic.Int64
}

// MetricsSnapshot is a point-in-time snapshot of metrics.
type MetricsSnapshot struct {
	ActiveConns int64 `json:"active_conns"`
	TotalConns  int64 `json:"total_conns"`
	TotalBytes  int64 `json:"total_bytes"`
	FailedConns int64 `json:"failed_conns"`
}

// TCPProxy handles bidirectional TCP proxying between client and backend.
type TCPProxy struct {
	poolMgr     *connpool.Manager
	checker     *health.Checker
	balancer    Balancer
	readTimeout time.Duration
	writeTimeout time.Duration
	Metrics     Metrics
}

// NewTCPProxy creates a new TCP proxy.
func NewTCPProxy(
	poolMgr *connpool.Manager,
	checker *health.Checker,
	balancer Balancer,
	readTimeout, writeTimeout time.Duration,
) *TCPProxy {
	return &TCPProxy{
		poolMgr:      poolMgr,
		checker:      checker,
		balancer:     balancer,
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
	}
}

// HandleConn is the ConnHandler used by the Reactor. It proxies data between
// the client connection and a backend chosen by the load balancer.
func (p *TCPProxy) HandleConn(clientConn net.Conn) {
	p.Metrics.ActiveConns.Add(1)
	p.Metrics.TotalConns.Add(1)
	defer func() {
		p.Metrics.ActiveConns.Add(-1)
		clientConn.Close()
	}()

	// Select a healthy backend.
	backends := p.checker.HealthyBackends()
	target := p.balancer.Pick(backends)
	if target == "" {
		log.Printf("[proxy] no healthy backend for client %s", clientConn.RemoteAddr())
		p.Metrics.FailedConns.Add(1)
		return
	}

	// Get a connection from the pool.
	pool := p.poolMgr.GetPool(target)
	backendConn, err := pool.Get()
	if err != nil {
		log.Printf("[proxy] failed to get backend conn to %s: %v", target, err)
		p.Metrics.FailedConns.Add(1)
		return
	}

	// Bidirectional copy.
	var wg sync.WaitGroup
	var clientErr, backendErr error

	wg.Add(2)

	// client → backend
	go func() {
		defer wg.Done()
		clientErr = p.pipe(backendConn, clientConn, p.readTimeout)
	}()

	// backend → client
	go func() {
		defer wg.Done()
		backendErr = p.pipe(clientConn, backendConn, p.readTimeout)
	}()

	wg.Wait()

	// Return or close the backend connection depending on errors.
	if clientErr != nil || backendErr != nil {
		pool.Close(backendConn)
	} else {
		pool.Put(backendConn)
	}
}

// pipe copies data from src to dst with timeout support.
// Returns nil on clean EOF, error otherwise.
func (p *TCPProxy) pipe(dst, src net.Conn, timeout time.Duration) error {
	buf := bufPool.Get().([]byte)
	defer bufPool.Put(buf)

	for {
		if timeout > 0 {
			src.SetReadDeadline(time.Now().Add(timeout))
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			if timeout > 0 {
				dst.SetWriteDeadline(time.Now().Add(p.writeTimeout))
			}
			written, writeErr := dst.Write(buf[:n])
			p.Metrics.TotalBytes.Add(int64(written))
			if writeErr != nil {
				return writeErr
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				// Signal the other side we're done writing.
				if tc, ok := dst.(*net.TCPConn); ok {
					tc.CloseWrite()
				}
				return nil
			}
			return readErr
		}
	}
}

// Snapshot returns current proxy metrics.
func (p *TCPProxy) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		ActiveConns: p.Metrics.ActiveConns.Load(),
		TotalConns:  p.Metrics.TotalConns.Load(),
		TotalBytes:  p.Metrics.TotalBytes.Load(),
		FailedConns: p.Metrics.FailedConns.Load(),
	}
}

// bufPool reuses 32KB buffers to reduce GC pressure under high concurrency.
var bufPool = sync.Pool{
	New: func() interface{} {
		b := make([]byte, 32*1024)
		return b
	},
}
