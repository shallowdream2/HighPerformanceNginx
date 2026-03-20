package connpool

import (
	"net"
	"testing"
	"time"
)

// startEchoServer starts a simple TCP echo server for testing.
func startEchoServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					c.Write(buf[:n])
				}
			}(conn)
		}
	}()
	return ln.Addr().String(), func() { ln.Close() }
}

func TestPoolGetPut(t *testing.T) {
	addr, cleanup := startEchoServer(t)
	defer cleanup()

	pool := NewPool(Options{
		Addr:        addr,
		MaxIdle:     4,
		MaxOpen:     8,
		IdleTimeout: 10 * time.Second,
		DialTimeout: 2 * time.Second,
	})
	defer pool.Shutdown()

	// Get a new connection (miss).
	conn, err := pool.Get()
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}

	// Put it back.
	pool.Put(conn)

	stats := pool.Stats()
	if stats.Misses != 1 {
		t.Errorf("expected 1 miss, got %d", stats.Misses)
	}
	if stats.Idle != 1 {
		t.Errorf("expected 1 idle, got %d", stats.Idle)
	}

	// Get again – should be a hit.
	conn2, err := pool.Get()
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	defer pool.Close(conn2)

	stats = pool.Stats()
	if stats.Hits != 1 {
		t.Errorf("expected 1 hit, got %d", stats.Hits)
	}
}

func TestPoolMaxOpen(t *testing.T) {
	addr, cleanup := startEchoServer(t)
	defer cleanup()

	pool := NewPool(Options{
		Addr:        addr,
		MaxIdle:     2,
		MaxOpen:     3,
		IdleTimeout: 10 * time.Second,
		DialTimeout: 2 * time.Second,
	})
	defer pool.Shutdown()

	var conns []net.Conn
	for i := 0; i < 3; i++ {
		c, err := pool.Get()
		if err != nil {
			t.Fatalf("Get() #%d error: %v", i, err)
		}
		conns = append(conns, c)
	}

	// 4th should fail.
	_, err := pool.Get()
	if err != ErrPoolExhausted {
		t.Errorf("expected ErrPoolExhausted, got %v", err)
	}

	for _, c := range conns {
		pool.Close(c)
	}
}

func TestPoolIdleTimeout(t *testing.T) {
	addr, cleanup := startEchoServer(t)
	defer cleanup()

	pool := NewPool(Options{
		Addr:        addr,
		MaxIdle:     4,
		MaxOpen:     8,
		IdleTimeout: 50 * time.Millisecond,
		DialTimeout: 2 * time.Second,
	})
	defer pool.Shutdown()

	conn, err := pool.Get()
	if err != nil {
		t.Fatal(err)
	}
	pool.Put(conn)

	// Wait for idle timeout.
	time.Sleep(100 * time.Millisecond)

	// Next Get should evict the stale connection and dial a new one.
	conn2, err := pool.Get()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(conn2)

	stats := pool.Stats()
	if stats.Timeouts != 1 {
		t.Errorf("expected 1 timeout, got %d", stats.Timeouts)
	}
}
