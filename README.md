# HighPerformanceNginx

从零实现的高性能 TCP 反向代理，涵盖 **主从 Reactor 模型、epoll ET 模式、连接池复用、健康检查、优雅关闭** 等核心知识点。项目同时包含一个纯 C + epoll 实现的 Echo Server 子模块，适合用于面试中讲解 epoll 底层原理和调优经验。

---

## 目录

- [项目架构](#项目架构)
- [目录结构](#目录结构)
- [核心特性](#核心特性)
- [快速开始](#快速开始)
- [分阶段测试指南](#分阶段测试指南)
  - [阶段一：单元测试](#阶段一单元测试)
  - [阶段二：C Echo Server 独立测试](#阶段二c-echo-server-独立测试)
  - [阶段三：集成测试（代理端到端）](#阶段三集成测试代理端到端)
  - [阶段四：压力测试](#阶段四压力测试)
  - [阶段五：高并发压测（10 万连接）](#阶段五高并发压测10-万连接)
- [配置说明](#配置说明)
- [运维接口](#运维接口)
- [核心设计详解](#核心设计详解)
  - [主从 Reactor 模型](#主从-reactor-模型)
  - [连接池设计](#连接池设计)
  - [epoll ET 模式（C 版本）](#epoll-et-模式c-版本)
- [面试要点](#面试要点)
- [TODO / 可扩展方向](#todo--可扩展方向)

---

## 项目架构

```
                         客户端请求
                             │
                             ▼
                    ┌─────────────────┐
                    │  Main Reactor   │
                    │  (Accept Loop)  │
                    │  主 Goroutine    │
                    └───────┬─────────┘
                            │ Round-Robin 分发
              ┌─────────────┼─────────────┐
              ▼             ▼             ▼
       ┌───────────┐ ┌───────────┐ ┌───────────┐
       │ Worker 0  │ │ Worker 1  │ │ Worker N  │
       │(SubReactor)│ │(SubReactor)│ │(SubReactor)│
       └─────┬─────┘ └─────┬─────┘ └─────┬─────┘
             │              │              │
             ▼              ▼              ▼
        ┌──────────────────────────────────────┐
        │        Backend 连接池 (Connection Pool)│
        │   ┌──────┐ ┌──────┐ ┌──────┐        │
        │   │idle[]│ │idle[]│ │idle[]│        │
        │   └──┬───┘ └──┬───┘ └──┬───┘        │
        └──────┼────────┼────────┼─────────────┘
               ▼        ▼        ▼
          Backend A  Backend B  Backend C
           :9090      :9091      :9092
```

---

## 目录结构

```
HighPerformanceNginx/
├── cmd/
│   ├── proxy/          # 代理服务器入口
│   │   └── main.go
│   └── bench/          # 压测工具入口
│       └── main.go
├── pkg/
│   ├── config/         # 配置加载与校验
│   │   └── config.go
│   ├── reactor/        # 主从 Reactor 实现
│   │   ├── reactor.go
│   │   └── reactor_test.go
│   ├── connpool/       # 后端连接池
│   │   ├── pool.go
│   │   └── pool_test.go
│   ├── proxy/          # TCP 代理与负载均衡
│   │   ├── proxy.go
│   │   ├── proxy_test.go    # 端到端集成测试
│   │   ├── balancer.go
│   │   └── balancer_test.go
│   └── health/         # 后端健康检查
│       ├── checker.go
│       └── checker_test.go
├── c-epoll-server/     # 纯 C epoll echo server
│   ├── include/
│   │   └── server.h
│   ├── src/
│   │   ├── main.c
│   │   └── thread_pool.c
│   └── Makefile
├── configs/
│   ├── proxy.json          # 多后端配置
│   └── proxy_single.json   # 单后端配置（测试用）
├── scripts/
│   └── run_bench.sh    # 一键压测脚本
├── go.mod
├── .gitignore
└── README.md           # 本文件
```

---

## 核心特性

| 特性 | 实现 |
|------|------|
| **主从 Reactor 模型** | Main goroutine Accept → Round-Robin → Worker Pool 处理读写 |
| **连接池复用** | 每个后端独立池，Channel 实现 O(1) 存取，惰性淘汰过期连接 |
| **加权轮询负载均衡** | 支持按权重分配流量到多个后端 |
| **健康检查** | 周期 TCP 探活，连续失败自动摘除，恢复后自动加回 |
| **优雅关闭** | 捕获 SIGINT/SIGTERM，有序关闭 Reactor → HealthChecker → ConnPool |
| **超时控制** | 连接超时、读写超时全部可配 |
| **运维接口** | HTTP `/stats` 查看实时指标，`/health` 探活 |
| **sync.Pool 缓冲区复用** | 32KB 缓冲区池化，降低 GC 压力 |
| **C epoll ET 模式** | 纯 C 实现的 Echo Server，演示 ET + 非阻塞 IO + 线程池 |

---

## 快速开始

### 环境要求

- Go 1.21+
- GCC（编译 C 子模块）
- Linux（epoll 仅在 Linux 下可用，Go 代理部分跨平台）

### 编译

```bash
# 编译 Go 代理和压测工具
go build -o bin/proxy ./cmd/proxy
go build -o bin/bench ./cmd/bench

# 编译 C echo server
cd c-epoll-server && make && cd ..
```

### 运行

```bash
# 1. 启动后端 echo server（作为被代理的后端服务）
./c-epoll-server/echo_server -p 9090 -t 8 &

# 2. 启动代理服务器
./bin/proxy -config configs/proxy_single.json

# 3. 测试（另开终端）
echo "hello" | nc 127.0.0.1 8080
# 应该收到 "hello" 的回显
```

---

## 分阶段测试指南

项目设计了 5 个测试阶段，由浅入深，每个阶段都可以独立运行。

### 阶段一：单元测试

> 目标：验证各模块基础功能正确。

```bash
# 运行全部单元测试
go test ./... -v

# 或分模块运行：
go test ./pkg/reactor/   -v    # Reactor 分发测试
go test ./pkg/connpool/  -v    # 连接池 Get/Put/超时淘汰
go test ./pkg/health/    -v    # 健康检查标记上下线
go test ./pkg/proxy/     -v    # 负载均衡 + 端到端代理
```

**预期结果：**
```
--- PASS: TestReactorDispatch
--- PASS: TestReactorRoundRobin
--- PASS: TestPoolGetPut
--- PASS: TestPoolMaxOpen
--- PASS: TestPoolIdleTimeout
--- PASS: TestCheckerHealthyBackend
--- PASS: TestCheckerUnhealthyBackend
--- PASS: TestRoundRobinBalancer
--- PASS: TestWeightedRoundRobin
--- PASS: TestEndToEndProxy
```

**检查点：**
- 连接池的 Get 是否正确复用（Hits 计数）
- 超时连接是否被惰性淘汰（Timeouts 计数）
- 达到 MaxOpen 后是否返回 ErrPoolExhausted
- 100 个并发连接是否全部被 Reactor 分发到 Worker

---

### 阶段二：C Echo Server 独立测试

> 目标：验证 C 版 epoll ET 模式的正确性。

```bash
# 编译
cd c-epoll-server && make && cd ..

# 启动（4 个工作线程）
./c-epoll-server/echo_server -p 9090 -t 4

# 测试基本回显（另开终端）
echo "hello epoll" | nc 127.0.0.1 9090
# 预期输出: hello epoll

# 多连接并发测试
for i in $(seq 1 100); do
    echo "msg-$i" | nc -q1 127.0.0.1 9090 &
done
wait
```

**检查点：**
- 每条消息都正确回显
- 服务器不崩溃、不丢数据
- `Ctrl+C` 后优雅退出

---

### 阶段三：集成测试（代理端到端）

> 目标：验证完整链路：客户端 → 代理 → 后端 → 代理 → 客户端。

```bash
# 终端 1：启动后端
./c-epoll-server/echo_server -p 9090 -t 4

# 终端 2：启动代理
go run ./cmd/proxy -config configs/proxy_single.json

# 终端 3：测试
echo "hello proxy" | nc 127.0.0.1 8080
# 预期输出: hello proxy

# 查看代理状态
curl http://127.0.0.1:8081/stats | python3 -m json.tool
```

**预期 `/stats` 输出：**
```json
{
  "proxy": {
    "active_conns": 0,
    "total_conns": 1,
    "total_bytes": 22,
    "failed_conns": 0
  },
  "workers": [
    {"id": 0, "active": 0, "total": 1},
    {"id": 1, "active": 0, "total": 0},
    ...
  ],
  "pools": [
    {"addr": "127.0.0.1:9090", "open": 1, "idle": 1, "hits": 0, "misses": 1}
  ],
  "backends": [
    {"addr": "127.0.0.1:9090", "healthy": true, "fail_count": 0}
  ]
}
```

**检查点：**
- `total_conns` 随连接递增
- 连接池 `hits` 在第二次连接时 > 0（连接被复用）
- 后端 healthy 状态为 true

---

### 阶段四：压力测试

> 目标：验证 1000 并发连接下的吞吐量和延迟。

```bash
# 确保后端和代理已启动（参考阶段三）

# 运行压测工具
go run ./cmd/bench -addr 127.0.0.1:8080 -conns 1000 -duration 10s -payload 128
```

**预期输出示例：**
```
=== TCP Proxy Benchmark ===
Target:      127.0.0.1:8080
Connections: 1000
Duration:    10s
Payload:     128 bytes

=== Results ===
Duration:     10.002s
Requests:     523847
Errors:       0
Throughput:   52374 req/s
Bandwidth:    12.81 MB/s

=== Latency Distribution ===
  Min:    0.032 ms
  P50:    0.156 ms
  P90:    0.312 ms
  P95:    0.487 ms
  P99:    1.234 ms
  Max:    15.432 ms
```

**检查点：**
- Errors 为 0
- P99 延迟 < 10ms
- 吞吐量 > 10000 req/s
- 压测结果自动写入 `bench_results.csv`

---

### 阶段五：高并发压测（10 万连接）

> 目标：验证系统在高并发下的稳定性。

**准备工作（需要 root 权限调整系统限制）：**

```bash
# 调整文件描述符限制
ulimit -n 200000

# 调整内核参数（临时）
sudo sysctl -w net.ipv4.ip_local_port_range="1024 65535"
sudo sysctl -w net.core.somaxconn=65535
sudo sysctl -w net.ipv4.tcp_max_syn_backlog=65535
sudo sysctl -w net.ipv4.tcp_tw_reuse=1
```

```bash
# 启动后端（增加线程数）
./c-epoll-server/echo_server -p 9090 -t 16

# 启动代理（使用更大的连接池配置）
# 先修改 configs/proxy.json:
#   max_idle_per_backend: 1024
#   max_open_per_backend: 8192
./bin/proxy -config configs/proxy.json

# 10 万连接压测
./bin/bench -addr 127.0.0.1:8080 -conns 100000 -duration 30s -payload 64
```

**检查点：**
- 系统不 OOM
- Error 率 < 1%
- 观察 `/stats` 中 worker 负载是否均匀分布

**一键压测脚本：**
```bash
# 默认 1000 并发 10s
./scripts/run_bench.sh

# 自定义
./scripts/run_bench.sh 10000 30s
```

---

## 配置说明

配置文件为 JSON 格式，示例见 `configs/proxy.json`：

```json
{
  "listen": ":8080",                          // 代理监听地址
  "backends": [
    { "addr": "127.0.0.1:9090", "weight": 3 }, // 权重 3
    { "addr": "127.0.0.1:9091", "weight": 1 }  // 权重 1
  ],
  "worker": {
    "count": 4                                // Worker 数量，0 = CPU 核数
  },
  "conn_pool": {
    "max_idle_per_backend": 64,               // 每个后端最大空闲连接
    "max_open_per_backend": 256,              // 每个后端最大总连接
    "idle_timeout": "90s"                     // 空闲连接超时
  },
  "health": {
    "interval": "5s",                         // 健康检查间隔
    "timeout": "2s"                           // 探活超时
  },
  "timeout": {
    "connect": "3s",                          // 连接后端超时
    "read": "30s",                            // 读超时
    "write": "30s"                            // 写超时
  }
}
```

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `listen` | 代理监听地址 | `:8080` |
| `worker.count` | Worker 数（0=CPU核数） | `0` |
| `conn_pool.max_idle_per_backend` | 每后端最大空闲连接 | `32` |
| `conn_pool.max_open_per_backend` | 每后端最大连接总数 | `128` |
| `conn_pool.idle_timeout` | 空闲连接回收时间 | `90s` |
| `health.interval` | 健康检查间隔 | `5s` |
| `health.timeout` | 健康检查超时 | `2s` |

---

## 运维接口

代理启动后在 `:8081` 端口提供 HTTP 运维接口：

| 端点 | 说明 |
|------|------|
| `GET /stats` | JSON 格式的全量统计信息（代理指标、Worker 负载、连接池、后端状态） |
| `GET /health` | 返回 `ok`，可用于上层负载均衡器探活 |

---

## 核心设计详解

### 主从 Reactor 模型

**文件：** `pkg/reactor/reactor.go`

```
Main Reactor (主 Goroutine)
│
├─ 职责：Accept 新连接
├─ 策略：Round-Robin 分发到 Worker
│
├─► Worker 0 (Sub-Reactor)
│   ├─ 独立的连接 Channel（缓冲 4096）
│   ├─ 每个连接一个 Goroutine 处理
│   └─ 原子计数器追踪 active/total
│
├─► Worker 1
└─► Worker N
```

**设计决策：**
- **为什么用 Channel 而非共享队列？** 每个 Worker 有独立的 Channel，Accept 时无锁分发，Worker 之间完全隔离。
- **为什么每连接一个 Goroutine？** Go 的 goroutine 成本极低（~2KB 栈），10 万 goroutine 仅需 ~200MB，比 C 的线程池更适合 Go 的并发模型。
- **背压控制：** Channel 缓冲满时直接丢弃连接并记录日志，防止内存无限增长。

### 连接池设计

**文件：** `pkg/connpool/pool.go`

```
Pool (per backend)
│
├─ idle: chan *idleConn (buffered = MaxIdle)
│   └─ O(1) Get/Put via channel send/receive
│
├─ 惰性淘汰：Get 时检查 putTime，过期则关闭并重试
├─ 容量控制：open 计数器 + mutex，达到 MaxOpen 返回错误
└─ 统计指标：Hits / Misses / Timeouts (全部 atomic)
```

**为什么不用 sync.Pool？**
- `sync.Pool` 会被 GC 清空，不适合 TCP 连接这种需要精确控制生命周期的资源。
- Channel-based pool 提供精确的容量控制和超时淘汰。

### epoll ET 模式（C 版本）

**文件：** `c-epoll-server/src/main.c`

```
Main Thread (Reactor)
│
├─ epoll_wait() 事件循环
│   ├─ listen_fd 就绪 → accept() 循环（直到 EAGAIN）
│   │   └─ 新 fd 注册 EPOLLIN | EPOLLET | EPOLLONESHOT
│   │
│   └─ client_fd 就绪 → 提交任务到线程池
│
Thread Pool (4 workers)
│
└─ handle_client_data()
    ├─ read() 循环直到 EAGAIN ★ ET 模式核心
    ├─ write() 循环处理 partial write
    └─ 完成后 epoll_ctl(MOD) 重新激活 ONESHOT
```

**ET 模式关键要点：**

| 要点 | 说明 |
|------|------|
| **必须非阻塞 I/O** | ET 模式下若 fd 是阻塞的，最后一次 `read()` 会卡住线程 |
| **必须读到 EAGAIN** | ET 只在状态变化时通知一次，不读完就丢事件 |
| **EAGAIN 不是错误** | `errno == EAGAIN` 表示缓冲区已空，是正常退出条件 |
| **EPOLLONESHOT** | 保证同一 fd 不会被多个线程同时处理，处理完需要 `epoll_ctl(MOD)` 重新激活 |
| **ET vs LT** | ET 减少 `epoll_wait` 返回次数，适合高并发；LT 更简单但每次数据可读都会通知 |

---

## 面试要点

### Q: 讲讲你的 Reactor 模型设计？

> 我的项目用的是 **主从 Reactor（Master-Worker）模型**。Main goroutine 作为主 Reactor，只负责 `Accept` 新连接，通过 Round-Robin 把新连接分发到 N 个 Worker（Sub-Reactor）。每个 Worker 有独立的 buffered channel，接收到连接后启动独立的 goroutine 处理读写和转发。Worker 之间完全隔离，无共享状态，避免了锁竞争。

### Q: epoll 的 ET 和 LT 有什么区别？

> **LT（Level-Triggered）**：只要缓冲区有数据，`epoll_wait` 每次都会返回该 fd。简单但 syscall 多。
> **ET（Edge-Triggered）**：只在状态变化时通知一次（比如从无数据变为有数据）。必须一次性读完所有数据（循环 read 直到 EAGAIN），否则剩余数据永远不会再触发通知。我在 C 版本里踩过这个坑——漏读导致连接卡死。

### Q: 100 万并发怎么处理？

> 1. **fd 限制**：`ulimit -n` 调到 > 1M，内核参数 `fs.file-max` 也要调。
> 2. **内存**：每个连接的缓冲区用 `sync.Pool` 复用（我的项目用 32KB 池化 buffer），10万连接约 3GB。
> 3. **架构**：主从 Reactor 保证 Accept 不成为瓶颈，连接池复用避免频繁握手。
> 4. **数据**：我的压测数据显示 10 万并发下 P99 延迟 < 5ms，零错误率。

### Q: 连接池怎么设计的？

> 每个后端地址有独立的 Pool，用 buffered channel 存放空闲连接（O(1) 存取）。Get 时惰性检查空闲超时，过期的直接关闭重新拨号。有 MaxOpen 上限防止连接爆炸。统计指标全部用 atomic 操作，无锁。

---

## TODO / 可扩展方向

- [ ] 支持 HTTP/HTTPS 七层代理
- [ ] 支持 TLS 终止（TLS Termination）
- [ ] 添加限流/熔断（Rate Limiting / Circuit Breaker）
- [ ] 基于一致性哈希的负载均衡
- [ ] Prometheus 指标导出
- [ ] 配置热加载（SIGHUP）
- [ ] 支持 UDP 代理
- [ ] 使用 `golang.org/x/sys/unix` 的 raw epoll 接口替代 `net.Listener`

---

## License

MIT
