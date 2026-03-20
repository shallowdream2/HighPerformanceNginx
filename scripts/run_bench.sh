#!/bin/bash
# run_bench.sh – Convenience script to run the full benchmark pipeline.
#
# Usage: ./scripts/run_bench.sh [CONNS] [DURATION]
# Example: ./scripts/run_bench.sh 10000 30s

set -euo pipefail

CONNS="${1:-1000}"
DURATION="${2:-10s}"
PROXY_ADDR="127.0.0.1:8080"
BACKEND_ADDR="127.0.0.1:9090"

echo "╔══════════════════════════════════════════════╗"
echo "║  HighPerformanceNginx Benchmark Pipeline     ║"
echo "╚══════════════════════════════════════════════╝"
echo ""

# Step 1: Build everything.
echo "[1/4] Building C echo server..."
(cd c-epoll-server && make clean && make)

echo "[2/4] Building Go proxy and bench tool..."
go build -o bin/proxy ./cmd/proxy
go build -o bin/bench ./cmd/bench

# Step 3: Start backend echo server.
echo "[3/4] Starting backend echo server on $BACKEND_ADDR..."
./c-epoll-server/echo_server -p 9090 -t 8 &
BACKEND_PID=$!
sleep 1

# Step 4: Start proxy.
echo "       Starting proxy on $PROXY_ADDR..."
./bin/proxy -config configs/proxy.json &
PROXY_PID=$!
sleep 1

# Cleanup function.
cleanup() {
    echo ""
    echo "[cleanup] Stopping proxy (PID $PROXY_PID) and backend (PID $BACKEND_PID)..."
    kill $PROXY_PID 2>/dev/null || true
    kill $BACKEND_PID 2>/dev/null || true
    wait $PROXY_PID 2>/dev/null || true
    wait $BACKEND_PID 2>/dev/null || true
    echo "[cleanup] Done."
}
trap cleanup EXIT

# Step 5: Run benchmark.
echo "[4/4] Running benchmark: $CONNS connections, $DURATION..."
echo ""
./bin/bench -addr "$PROXY_ADDR" -conns "$CONNS" -duration "$DURATION" -payload 128

# Print proxy stats.
echo ""
echo "=== Proxy Stats ==="
curl -s http://127.0.0.1:8081/stats | python3 -m json.tool 2>/dev/null || \
    curl -s http://127.0.0.1:8081/stats
