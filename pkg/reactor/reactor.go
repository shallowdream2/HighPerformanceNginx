// Package reactor implements the Master-Worker Reactor model.
//
// Architecture:
//
//	                 ┌──────────────────┐
//	                 │  Main Reactor    │
//	                 │  (Accept Loop)   │
//	                 └───────┬──────────┘
//	                         │ dispatch new conn
//	          ┌──────────────┼──────────────┐
//	          ▼              ▼              ▼
//	   ┌────────────┐ ┌────────────┐ ┌────────────┐
//	   │  Worker 0  │ │  Worker 1  │ │  Worker N  │
//	   │ (SubReactor)│ │ (SubReactor)│ │ (SubReactor)│
//	   └────────────┘ └────────────┘ └────────────┘
//
// The main reactor goroutine accepts new connections and dispatches them
// to worker goroutines using round-robin. Each worker manages its own set
// of connections independently, achieving lock-free per-worker processing.
package reactor

import (
	"log"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
)

// ConnHandler is called by a worker when a new connection is dispatched to it.
// The handler is responsible for the full lifecycle of the connection (read, proxy, close).
type ConnHandler func(conn net.Conn)

// Reactor implements the Master-Worker Reactor pattern.
type Reactor struct {
	listener   net.Listener
	workers    []*Worker
	workerNum  int
	handler    ConnHandler
	nextWorker atomic.Uint64
	wg         sync.WaitGroup
	stopCh     chan struct{}
}

// New creates a Reactor with the given number of workers.
// If workerNum <= 0, it defaults to runtime.NumCPU().
func New(workerNum int, handler ConnHandler) *Reactor {
	if workerNum <= 0 {
		workerNum = runtime.NumCPU()
	}
	r := &Reactor{
		workerNum: workerNum,
		handler:   handler,
		stopCh:    make(chan struct{}),
	}
	r.workers = make([]*Worker, workerNum)
	for i := 0; i < workerNum; i++ {
		r.workers[i] = newWorker(i, handler)
	}
	return r
}

// Serve starts the main reactor accept loop on the given listener.
// It blocks until Stop is called or the listener is closed.
func (r *Reactor) Serve(ln net.Listener) error {
	r.listener = ln
	// Start all workers.
	for _, w := range r.workers {
		r.wg.Add(1)
		go func(w *Worker) {
			defer r.wg.Done()
			w.Run()
		}(w)
	}
	log.Printf("[reactor] started %d workers, accepting on %s", r.workerNum, ln.Addr())

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-r.stopCh:
				return nil // graceful shutdown
			default:
				log.Printf("[reactor] accept error: %v", err)
				continue
			}
		}
		// Round-robin dispatch to workers.
		idx := r.nextWorker.Add(1) - 1
		r.workers[idx%uint64(r.workerNum)].Dispatch(conn)
	}
}

// Stop gracefully shuts down the reactor.
func (r *Reactor) Stop() {
	close(r.stopCh)
	if r.listener != nil {
		r.listener.Close()
	}
	for _, w := range r.workers {
		w.Stop()
	}
	r.wg.Wait()
	log.Println("[reactor] all workers stopped")
}

// Stats returns current connection counts per worker.
func (r *Reactor) Stats() []WorkerStats {
	stats := make([]WorkerStats, len(r.workers))
	for i, w := range r.workers {
		stats[i] = w.Stats()
	}
	return stats
}

// Worker is a sub-reactor that handles a set of connections.
type Worker struct {
	id      int
	connCh  chan net.Conn
	handler ConnHandler
	stopCh  chan struct{}
	active  atomic.Int64
	total   atomic.Int64
}

// WorkerStats holds statistics for a single worker.
type WorkerStats struct {
	ID     int   `json:"id"`
	Active int64 `json:"active"`
	Total  int64 `json:"total"`
}

func newWorker(id int, handler ConnHandler) *Worker {
	return &Worker{
		id:      id,
		connCh:  make(chan net.Conn, 4096), // buffered to avoid blocking accept
		handler: handler,
		stopCh:  make(chan struct{}),
	}
}

// Run is the worker's event loop.
func (w *Worker) Run() {
	log.Printf("[worker-%d] started", w.id)
	for {
		select {
		case conn := <-w.connCh:
			w.active.Add(1)
			w.total.Add(1)
			// Each connection is handled in its own goroutine within the worker's domain.
			// This mirrors how real sub-reactors manage multiple connections.
			go func() {
				defer w.active.Add(-1)
				w.handler(conn)
			}()
		case <-w.stopCh:
			log.Printf("[worker-%d] stopping", w.id)
			return
		}
	}
}

// Dispatch sends a new connection to this worker.
func (w *Worker) Dispatch(conn net.Conn) {
	select {
	case w.connCh <- conn:
	default:
		// Worker queue is full, drop the connection.
		log.Printf("[worker-%d] dispatch queue full, dropping connection from %s", w.id, conn.RemoteAddr())
		conn.Close()
	}
}

// Stop signals the worker to shut down.
func (w *Worker) Stop() {
	close(w.stopCh)
}

// Stats returns statistics for this worker.
func (w *Worker) Stats() WorkerStats {
	return WorkerStats{
		ID:     w.id,
		Active: w.active.Load(),
		Total:  w.total.Load(),
	}
}
