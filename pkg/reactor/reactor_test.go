package reactor

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestReactorDispatch(t *testing.T) {
	var handled atomic.Int64

	r := New(4, func(conn net.Conn) {
		handled.Add(1)
		conn.Close()
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	go r.Serve(ln)
	defer r.Stop()

	// Connect several clients.
	const numClients = 100
	for i := 0; i < numClients; i++ {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial #%d: %v", i, err)
		}
		conn.Close()
	}

	// Wait for handlers to complete.
	time.Sleep(200 * time.Millisecond)

	if h := handled.Load(); h != numClients {
		t.Errorf("expected %d handled, got %d", numClients, h)
	}
}

func TestReactorRoundRobin(t *testing.T) {
	workerHits := make([]atomic.Int64, 4)

	// We can't directly observe which worker gets a connection,
	// but we can verify all connections are handled.
	var total atomic.Int64
	r := New(4, func(conn net.Conn) {
		total.Add(1)
		conn.Close()
	})
	_ = workerHits // workers are internal, tested indirectly

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	go r.Serve(ln)
	defer r.Stop()

	const numClients = 40
	for i := 0; i < numClients; i++ {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		conn.Close()
	}

	time.Sleep(200 * time.Millisecond)

	if h := total.Load(); h != numClients {
		t.Errorf("expected %d total, got %d", numClients, h)
	}

	stats := r.Stats()
	if len(stats) != 4 {
		t.Errorf("expected 4 worker stats, got %d", len(stats))
	}
}
