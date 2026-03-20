package proxy

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/shallowdream2/HighPerformanceNginx/pkg/connpool"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/health"
	"github.com/shallowdream2/HighPerformanceNginx/pkg/reactor"
)

// startEchoBackend starts a simple echo server for integration tests.
func startEchoBackend(t *testing.T) (string, func()) {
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
				io.Copy(c, c) // echo
			}(conn)
		}
	}()
	return ln.Addr().String(), func() { ln.Close() }
}

func TestEndToEndProxy(t *testing.T) {
	// Start backend.
	backendAddr, cleanupBackend := startEchoBackend(t)
	defer cleanupBackend()

	// Health checker.
	checker := health.NewChecker(100*time.Millisecond, 1*time.Second)
	checker.AddBackend(backendAddr)
	checker.Start()
	defer checker.Stop()

	time.Sleep(300 * time.Millisecond) // let health check pass

	// Connection pool.
	poolMgr := connpool.NewManager(func(addr string) connpool.Options {
		return connpool.Options{
			Addr:        addr,
			MaxIdle:     4,
			MaxOpen:     16,
			IdleTimeout: 30 * time.Second,
			DialTimeout: 2 * time.Second,
		}
	})
	defer poolMgr.Shutdown()

	// Balancer.
	balancer := &RoundRobinBalancer{}

	// TCP proxy.
	tcpProxy := NewTCPProxy(poolMgr, checker, balancer, 5*time.Second, 5*time.Second)

	// Reactor.
	r := reactor.New(2, tcpProxy.HandleConn)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go r.Serve(ln)
	defer r.Stop()

	// Test: connect through proxy, send data, expect echo.
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	msg := []byte("hello proxy!")
	conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(msg); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, len(msg))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}

	if string(buf) != string(msg) {
		t.Errorf("expected %q, got %q", msg, buf)
	}

	// Check metrics.
	snap := tcpProxy.Snapshot()
	if snap.TotalConns < 1 {
		t.Error("expected at least 1 total conn in metrics")
	}
}
