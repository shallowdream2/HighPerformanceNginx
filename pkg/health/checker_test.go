package health

import (
	"net"
	"testing"
	"time"
)

func TestCheckerHealthyBackend(t *testing.T) {
	// Start a dummy server.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	checker := NewChecker(100*time.Millisecond, 1*time.Second)
	checker.AddBackend(ln.Addr().String())
	checker.Start()
	defer checker.Stop()

	time.Sleep(300 * time.Millisecond)

	if !checker.IsHealthy(ln.Addr().String()) {
		t.Error("expected backend to be healthy")
	}

	backends := checker.HealthyBackends()
	if len(backends) != 1 {
		t.Errorf("expected 1 healthy backend, got %d", len(backends))
	}
}

func TestCheckerUnhealthyBackend(t *testing.T) {
	checker := NewChecker(100*time.Millisecond, 200*time.Millisecond)
	checker.AddBackend("127.0.0.1:1") // nothing listening on port 1

	checker.Start()
	defer checker.Stop()

	// After a few check intervals, should be marked unhealthy.
	time.Sleep(600 * time.Millisecond)

	if checker.IsHealthy("127.0.0.1:1") {
		t.Error("expected backend to be unhealthy")
	}

	status := checker.AllStatus()
	if len(status) != 1 {
		t.Fatalf("expected 1 status entry, got %d", len(status))
	}
	if status[0].Healthy {
		t.Error("expected unhealthy status")
	}
}
