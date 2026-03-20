// Command bench is a TCP load testing tool for the proxy.
//
// It opens many concurrent connections and sends data, measuring throughput
// and latency distribution (p50, p90, p99).
//
// Usage:
//
//	go run ./cmd/bench -addr :8080 -conns 1000 -duration 10s -payload 128
package main

import (
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "target address")
	conns := flag.Int("conns", 1000, "number of concurrent connections")
	duration := flag.Duration("duration", 10*time.Second, "test duration")
	payloadSize := flag.Int("payload", 128, "payload size in bytes")
	flag.Parse()

	payload := make([]byte, *payloadSize)
	for i := range payload {
		payload[i] = byte('A' + i%26)
	}

	fmt.Printf("=== TCP Proxy Benchmark ===\n")
	fmt.Printf("Target:      %s\n", *addr)
	fmt.Printf("Connections: %d\n", *conns)
	fmt.Printf("Duration:    %s\n", *duration)
	fmt.Printf("Payload:     %d bytes\n", *payloadSize)
	fmt.Println()

	var (
		totalRequests atomic.Int64
		totalBytes    atomic.Int64
		totalErrors   atomic.Int64
		latencies     []float64
		latMu         sync.Mutex
	)

	start := time.Now()
	deadline := start.Add(*duration)
	var wg sync.WaitGroup

	for i := 0; i < *conns; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
			if err != nil {
				totalErrors.Add(1)
				return
			}
			defer conn.Close()

			readBuf := make([]byte, *payloadSize)

			for time.Now().Before(deadline) {
				reqStart := time.Now()

				conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_, err := conn.Write(payload)
				if err != nil {
					totalErrors.Add(1)
					return
				}

				conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				_, err = io.ReadFull(conn, readBuf)
				if err != nil {
					totalErrors.Add(1)
					return
				}

				lat := time.Since(reqStart).Seconds() * 1000 // ms
				totalRequests.Add(1)
				totalBytes.Add(int64(*payloadSize * 2)) // write + read

				latMu.Lock()
				latencies = append(latencies, lat)
				latMu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Compute stats.
	reqs := totalRequests.Load()
	errs := totalErrors.Load()
	bytes := totalBytes.Load()

	fmt.Printf("=== Results ===\n")
	fmt.Printf("Duration:     %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Requests:     %d\n", reqs)
	fmt.Printf("Errors:       %d\n", errs)
	fmt.Printf("Throughput:   %.0f req/s\n", float64(reqs)/elapsed.Seconds())
	fmt.Printf("Bandwidth:    %.2f MB/s\n", float64(bytes)/elapsed.Seconds()/1024/1024)

	if len(latencies) > 0 {
		sort.Float64s(latencies)
		fmt.Printf("\n=== Latency Distribution ===\n")
		fmt.Printf("  Min:    %.3f ms\n", latencies[0])
		fmt.Printf("  P50:    %.3f ms\n", percentile(latencies, 0.50))
		fmt.Printf("  P90:    %.3f ms\n", percentile(latencies, 0.90))
		fmt.Printf("  P95:    %.3f ms\n", percentile(latencies, 0.95))
		fmt.Printf("  P99:    %.3f ms\n", percentile(latencies, 0.99))
		fmt.Printf("  Max:    %.3f ms\n", latencies[len(latencies)-1])
		fmt.Printf("  Avg:    %.3f ms\n", avg(latencies))
		fmt.Printf("  StdDev: %.3f ms\n", stddev(latencies))
	}

	// Write CSV for further analysis.
	if len(latencies) > 0 {
		f, err := os.Create("bench_results.csv")
		if err == nil {
			defer f.Close()
			fmt.Fprintln(f, "latency_ms")
			for _, l := range latencies {
				fmt.Fprintf(f, "%.3f\n", l)
			}
			fmt.Println("\nLatency data written to bench_results.csv")
		}
	}
}

func percentile(sorted []float64, p float64) float64 {
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func avg(vals []float64) float64 {
	sum := 0.0
	for _, v := range vals {
		sum += v
	}
	return sum / float64(len(vals))
}

func stddev(vals []float64) float64 {
	mean := avg(vals)
	sum := 0.0
	for _, v := range vals {
		d := v - mean
		sum += d * d
	}
	return math.Sqrt(sum / float64(len(vals)))
}
