# KamaRPC-Go

基于Go语言设计并实现高并发RPC通信框架KamaRPC-Go，支持TCP长连接、自定义二进制协议、多路复用、服务注册发现、负载均衡、超时控制和优雅关闭等能力，用于提升后台服务间通信的稳定性、扩展性和工程可维护性，用于提升后端服务间通信的稳定性、扩展性和工程可维护性

---

## 架构概览

```
 ┌──────────────────────────────────────────────────────────┐
 │                        Client                            │
 │                                                          │
 │  ┌──────────┐   ┌──────────┐   ┌──────────────────┐    │
 │  │  Token   │   │ Circuit  │   │ Connection Pool  │    │
 │  │ Bucket   │──→│ Breaker  │──→│ (per address)    │    │
 │  │ (限流)   │   │ (熔断)   │   │ (连接复用)       │    │
 │  └──────────┘   └──────────┘   └──────────────────┘    │
 │                                                          │
 │  ┌──────────────────────────────────────────────────┐    │
 │  │        Load Balancer (负载均衡)                   │    │
 │  │   RoundRobin / Random / WeightedRoundRobin        │    │
 │  └──────────────────────────────────────────────────┘    │
 │                                                          │
 │  ┌──────────┐                                           │
 │  │ Registry │ ←── etcd (服务发现，长 Watch)             │
 │  └──────────┘                                           │
 └──────────────────────────────────────────────────────────┘
          │
          │  自定义 TCP 协议 (Magic + HeaderLen + BodyLen)
          │  Codec: JSON / Protobuf  +  Gzip 压缩
          │
          ▼
 ┌──────────────────────────────────────────────────────────┐
 │                        Server                            │
 │                                                          │
 │  ┌──────────┐   ┌──────────┐   ┌──────────────────┐    │
 │  │  Token   │   │ Handler  │   │  Service Map     │    │
 │  │ Bucket   │──→│(reflect  │   │  Arith / Arith2  │    │
 │  │ (限流)   │   │ invoke)  │   │  ...             │    │
 │  └──────────┘   └──────────┘   └──────────────────┘    │
 │                                                          │
 │  • Per-connection goroutine (每连接一个协程串行处理)     │
 │  • TCP 粘包处理 (PacketBuffer 滑动窗口)                 │
 └──────────────────────────────────────────────────────────┘
```

### 模块说明

| 模块 | 路径 | 功能 |
|------|------|------|
| **protocol** | `internal/protocol/` | 自定义 TCP 协议编解码（Magic=0x1234, HeaderLen, BodyLen） |
| **codec** | `internal/codec/` | 序列化（JSON/Protobuf）+ Gzip 压缩 |
| **registry** | `internal/registry/` | etcd 服务注册与发现，支持 Watch 实时更新 |
| **transport** | `internal/transport/` | TCP 连接管理、连接池、Future 异步模型 |
| **loadbalance** | `internal/loadbalance/` | 负载均衡：RoundRobin / Random / WeightedRR |
| **breaker** | `internal/breaker/` | 熔断器：Closed → Open → HalfOpen 三态切换 |
| **limiter** | `internal/limiter/` | 令牌桶限流器 |
| **server** | `internal/server/` | 服务端：注册服务、反射调用、TCP 监听 |
| **client** | `internal/client/` | 客户端：服务发现、负载均衡、熔断、连接池 |
| **api** | `pkg/api/` | 共享的 RPC 接口定义（Args, Reply, Arith 服务） |

---

## 环境准备

### 1. 安装 Go

- 下载地址：https://go.dev/dl/ 
- 本项目要求 Go ≥ 1.25，推荐 Go 1.26+
- 安装后验证：

```bash
go version
# go version go1.26.4 windows/amd64
```



### 2. 安装 etcd

etcd 是服务注册中心，Server 启动时把自身注册到 etcd，Client 从 etcd 发现可用节点。

- GitHub Release：https://github.com/etcd-io/etcd/releases
- 下载对应平台的压缩包（Windows 选 `etcd-v3.x.x-windows-amd64.zip`）
- 解压后得到 `etcd.exe` 和 `etcdctl.exe`



### 3. 启动 etcd

打开一个新的终端窗口，执行：

```bash
# Windows 命令行
etcd --data-dir=D:\tools\etcd\data

# 或 Linux/Mac
etcd --data-dir=/tmp/etcd-data
```

> 默认监听 `localhost:2379`，启动后可访问 http://localhost:2379/health 验证健康状态。

**保持这个终端窗口不要关闭**，etcd 需要在后台持续运行。

### 4. 克隆项目

```bash
git clone <仓库地址>
cd KamaRPC-Go
```

### 5. 下载依赖

```bash
go mod download
```

---

## 项目结构

```
KamaRPC-Go/
├── cmd/
│   ├── client/          # 客户端示例（周期性 RPC 调用）
│   ├── server1/         # 服务端示例1（:9090，注册 Arith + Arith2）
│   ├── server2/         # 服务端示例2（:9091，只注册 Arith）
│   ├── bench1/          # 压测方案1：固定请求数模式
│   └── bench2/          # 压测方案2：固定时长模式
├── internal/
│   ├── protocol/        # 自定义协议编解码
│   ├── codec/           # 序列化 & 压缩
│   ├── registry/        # etcd 注册中心
│   ├── transport/       # TCP 传输层
│   ├── loadbalance/     # 负载均衡
│   ├── breaker/         # 熔断器
│   ├── limiter/         # 限流器
│   ├── server/          # 服务端核心
│   └── client/          # 客户端核心
├── pkg/
│   └── api/             # 共享 RPC 接口定义
├── go.mod
└── go.sum
```

---

## 运行方式

### 第一步：启动 etcd（如未启动）

打开 **终端1**，执行：

```bash
# 启动 etcd 注册中心
etcd --data-dir=D:\tools\etcd\data
```

看到类似以下输出说明启动成功：
```
{"level":"info","msg":"ready to serve client requests"}
```

### 第二步：启动 RPC 服务端

打开 **终端2**，进入项目目录，执行：

```bash
# 构建 server1
go build -o server1.exe ./cmd/server1/

# 运行 server1（PowerShell 必须加 .\ 前缀）
.\server1.exe
```

输出：
```
server started at :9090
```

> server1 监听 `:9090`，注册了两个服务：`Arith`（Add/Mul）和 `Arith2`（Add/Mul）。

也可以同时启动 server2（需要新终端）：

```bash
go build -o server2.exe ./cmd/server2/
.\server2.exe
# server started at :9091
```

> server2 监听 `:9091`，只注册了 `Arith` 服务，用于演示多节点负载均衡。

### 第三步：运行客户端

打开 **终端3**，进入项目目录，执行：

```bash
# 构建 client
go build -o client.exe ./cmd/client/

# 运行 client（每 5 秒发送一轮请求）
.\client.exe
```

输出示例：
```
开始周期性发送请求...
====== 新一轮请求 ======
选择的地址为: localhost:9090
需要等待 3 个任务完成
Add 0+0 result: 0
Add 1+1 result: 2
Add 2+2 result: 4
====== 新一轮请求 ======
选择的地址为: localhost:9090
需要等待 3 个任务完成
Add 3+3 result: 6
Add 4+4 result: 8
Add 5+5 result: 10
```

### 第四步：停止服务

在各终端窗口中按 `Ctrl+C` 即可优雅关闭：
```
graceful shutdown...
server shutdown complete
```

---

## 压测

项目提供了 **两种压测方案**，实现思路不同，适用于不同的压测场景。

### 压测方案一：固定请求数模式（bench1）

**核心思路**：预先确定总请求数 N，划分为 M 个并发的客户端协程，每个协程内部采用**异步批量发送**的模式。

```
         ┌─ 协程1 ─────────────────────────────┐
         │  batch(1..100) → Future.Wait        │
         │  batch(101..200) → Future.Wait      │
         │  ...                                │
         └──────────────────────────────────────┘
N 个请求  ┌─ 协程2 ─────────────────────────────┐  → 统计
         │  batch(1..100) → Future.Wait        │        QPS
         │  ...                                │        平均延迟
         └──────────────────────────────────────┘        成功率
         ┌─ 协程M ─────────────────────────────┐
         │  ...                                │
         └──────────────────────────────────────┘
```

**特点**：
- 使用 `InvokeAsync` 返回 `Future`，一批请求同时发出后再统一等待
- 批处理（batch）减少协程切换开销，模拟真实高吞吐场景
- 请求总数固定，适合测 **最大 QPS / 极限吞吐**

**运行方式**：

```bash
# 构建
go build -o bench1.exe ./cmd/bench1/

# 运行（使用默认参数：100 并发，10000 请求，批大小 100）
.\bench1.exe

# 自定义参数
.\bench1.exe -c 200 -n 50000 -b 200 -etcd localhost:2379 -s Arith -m Add
```

**参数说明**：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `-c` | 100 | 并发客户端协程数 |
| `-n` | 10000 | 请求总数 |
| `-b` | 100 | 批处理大小（每批同时发出的异步请求数） |
| `-etcd` | localhost:2379 | etcd 地址 |
| `-s` | Arith | 服务名 |
| `-m` | Add | 方法名 |

**输出示例**：
```
Starting benchmark: concurrency=100, total=10000, batch=100

Benchmark Result:
Total Requests: 10000
Concurrency:    100
Batch Size:     100
Duration:       3.2s
Success:        10000
Failed:         0
QPS:            3125.00
Avg Latency:    28.50 ms
```

---

### 压测方案二：固定时长模式（bench2）

**核心思路**：设定一个持续时间 D，在这段时间内每个协程不断**同步**发送请求，持续到时间截止。

```
时间轴 ──────────────────────────────── D 秒 ────────────────────────→

协程1:  Invoke → Invoke → Invoke → Invoke → ... (到时间停止)
协程2:  Invoke → Invoke → Invoke → Invoke → ... (到时间停止)
...
协程M:  Invoke → Invoke → Invoke → Invoke → ... (到时间停止)

                          ↓ 收集所有延迟数据 ↓
                    ┌─────────────────────────┐
                    │ 排序 → P50 / P90 / P99  │
                    │ 统计 QPS、成功率        │
                    └─────────────────────────┘
```

**特点**：
- 使用同步 `Invoke` 接口（内部 = InvokeAsync + Wait）
- 通过 `context.WithTimeout` 精确控制压测时长
- 记录每一次请求的延迟，排序后计算 **P50 / P90 / P99 分位数**
- 适合测 **长期稳定性 / 延迟分布**

**运行方式**：

```bash
# 构建
go build -o bench2.exe ./cmd/bench2/

# 运行（使用默认参数：50 并发，持续 10 秒）
.\bench2.exe

# 自定义参数
.\bench2.exe -c 200 -d 30 -etcd localhost:2379 -s Arith -m Add
```

**参数说明**：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `-c` | 50 | 并发客户端协程数 |
| `-d` | 10 | 压测持续时间（秒） |
| `-etcd` | localhost:2379 | etcd 地址 |
| `-s` | Arith | 服务名 |
| `-m` | Add | 方法名 |

**输出示例**：
```
Starting benchmark: concurrency=50 duration=10s

========= Benchmark Result =========
Duration:        10s
Total Requests:  45032
Success:         45032
Failed:          0
QPS:             4503.20
Avg Latency:     11.20 ms
P50 Latency:     10.50 ms
P90 Latency:     15.80 ms
P99 Latency:     22.30 ms
```

---

### 两种压测方案对比

| 维度 | bench1（固定请求数） | bench2（固定时长） |
|------|---------------------|---------------------|
| **调用方式** | `InvokeAsync` + Future 异步批量 | `Invoke` 同步逐个 |
| **控制方式** | 预先确定请求总数 N | `context.WithTimeout` 控制时长 D |
| **批处理** | 是（一批异步发出后统一等待） | 否（一次一个同步请求） |
| **延迟统计** | 平均延迟 | P50 / P90 / P99 分位数 |
| **适用场景** | 测极限吞吐 / 最大 QPS | 测长期稳定性 / 延迟分布 |
| **核心代码** | [cmd/bench1/main.go](cmd/bench1/main.go) | [cmd/bench2/main.go](cmd/bench2/main.go) |

**如何选择**：
- 想知道"这个系统最多能扛多少 QPS" → 用 **bench1**，逐步增大 `-c` 和 `-n`
- 想知道"在固定负载下，99% 的请求延迟是多少" → 用 **bench2**，设定 `-d 60` 观察长稳表现
- 两个配合使用：先用 bench1 摸到 QPS 上限，再用 bench2 在 70%~80% 上限负载下跑长稳

---

## 核心设计细节

### 自定义 TCP 协议

```
┌──────────┬───────────┬───────────┬──────────────┬──────────────┐
│  Magic   │ HeaderLen │ BodyLen   │   Header     │    Body      │
│  2 bytes │  4 bytes  │  4 bytes  │  (JSON编码)  │  (实际数据)   │
│  0x1234  │           │           │              │              │
└──────────┴───────────┴───────────┴──────────────┴──────────────┘
```

`PacketBuffer` 使用滑动窗口处理 TCP 粘包，完整读取一个包后才返回。

### 调用链路

```
Client.InvokeAsync()
  → TokenBucket.Allow()          // 1. 限流检查
  → Registry.Discover()          // 2. 服务发现
  → LoadBalancer.Select()        // 3. 负载均衡
  → CircuitBreaker.Allow()       // 4. 熔断检查
  → ConnectionPool.Acquire()     // 5. 获取连接
  → TCPClient.SendAsync()        // 6. 发送请求
       → TCPConnection.Write()   //    编码 + 压缩 + 发送
       → return Future           //    立即返回 Future
  → readLoop()                   // 7. 后台读取响应
       → Future.Done(body, err)  //    唤醒等待者
  → Future.GetResult(reply)      // 8. 解码获取结果
```

### 熔断器状态机

```
         failureRate ≥ threshold
  Closed ──────────────────────────→ Open
    ↑                                  │
    │                    timeout 到期   │
    │   HalfOpen ←────────────────────┘
    │      │
    │      ├── 探测成功 → Closed
    │      └── 探测失败 → Open
    └──────────────────────────────────
```

### 反射调用（net/rpc 风格）

Handler 通过反射匹配方法签名 `func(service *T, req *Args, reply *Reply) error`，自动完成请求反序列化 → 方法调用 → 响应序列化。

---

## 开发计划 (TODO)

- [ ] 请求级别并发（当前是连接级别串行）
- [ ] 流式传输支持
- [ ] 更多序列化协议（MessagePack 等）
- [ ] 拦截器/中间件链
- [ ] 健康检查与心跳保活

---

## License

MIT
