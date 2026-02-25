# Scalable Log Analyzer (Lab 4)

A distributed log analysis system that scales across multiple machines. Builds on the file transfer system from Lab 3, reusing the protobuf messaging layer and TCP communication framework.

## Prerequisites

- Go 1.21+
- `protoc` (Protocol Buffers compiler)
- `protoc-gen-go`: `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`

## Build

```bash
make proto   # only if .proto changes
make         # builds all binaries
```

## Usage

### Log Analyzer Server (laserver)

```bash
./bin/laserver <port>
```

Start one or more instances on different machines/ports:

```bash
./bin/laserver 9001   # on machine 1
./bin/laserver 9002   # on machine 2
./bin/laserver 9003   # on machine 3
```

### Log Analyzer Client (laclient)

```bash
./bin/laclient <logfile> <server1:port> [server2:port ...]
```

Example:

```bash
./bin/laclient /var/log/syslog orion01:9001 orion02:9002 mc01:9003
```

## Architecture

```
laclient                         laserver(s)
┌───────────────────┐          ┌──────────────┐
│ 1. Read log file  │          │              │
│ 2. Chunk (1000    │──tasks──▶│ Parse lines  │
│    lines each)    │          │ Count levels │
│ 3. Round-robin    │          │ Count sources│
│    distribute     │◀─results─│              │
│ 4. Merge results  │          └──────────────┘
│ 5. Print output   │          ┌──────────────┐
│    + benchmarks   │──tasks──▶│  laserver #2 │
│                   │◀─results─│              │
└───────────────────┘          └──────────────┘
```

### Protocol (protobuf over TCP)

All messages are wrapped in a `Wrapper` oneof and framed with an 8-byte little-endian length prefix.

| Message | Direction | Purpose |
|---------|-----------|---------|
| `LogTask` | client → server | Batch of log lines to analyze |
| `LogResult` | server → client | Per-task acknowledgment with partial counts |
| `ResultRequest` | client → server | Request final aggregated results |
| `ResultResponse` | server → client | Server's total level/source counts |

### Workflow

1. Client connects to all servers (one TCP connection per server)
2. Client reads the log file and splits into 1000-line chunks
3. Each chunk is sent as a `LogTask` to servers via round-robin, using one goroutine per server for parallel dispatch
4. Server parses each line, extracts log level (`[INFO]`, `[ERROR]`, etc.) and source, updates internal counters
5. After all tasks are sent, client sends `ResultRequest` to each server concurrently
6. Client merges all `ResultResponse` maps and prints the consolidated output with benchmarks

## Benchmark Results

Tested locally with 100,000 log lines, chunk size = 1000 lines.

| Servers | File Read | Distribute | Collect | Total Time | Throughput |
|---------|-----------|------------|---------|------------|------------|
| 1 | 78.6ms | 92.2ms | 0.2ms | 96.0ms | 1,042,139 lines/sec |
| 2 | 7.5ms | 18.0ms | 0.2ms | 22.1ms | 4,517,077 lines/sec |
| 4 | 9.0ms | 12.7ms | 0.3ms | 18.3ms | 5,456,555 lines/sec |
| 8 | 10.7ms | 11.1ms | 0.4ms | 19.1ms | 5,233,855 lines/sec |

### 1. Comparison with Previous Log Analyzer

The single-server distributed version (~1M lines/sec) has higher overhead than a purely local in-process log analyzer would, due to protobuf serialization, TCP transmission, and the synchronous send-then-wait-for-ack pattern per chunk. However, at 2 servers the throughput jumps to ~4.5M lines/sec because the client sends to both servers in parallel via separate goroutines, effectively overlapping network I/O and server-side processing.

The key advantage of the distributed approach is **horizontal scalability**: as log files grow to millions or billions of lines, we can add more servers across the cluster rather than being bottlenecked by a single machine's CPU or memory.

### 2. Breaking Point for Scaling Out

With 100K lines on localhost, the breaking point is around **4 servers**:

- 1 → 2 servers: **4.3x speedup** (parallel dispatch eliminates the single-server bottleneck)
- 2 → 4 servers: **1.2x speedup** (diminishing returns)
- 4 → 8 servers: **0.96x** (slightly slower — overhead exceeds benefit)

On localhost, the bottleneck shifts from server processing to:
1. **Serialization overhead**: protobuf marshaling/unmarshaling for each 1000-line chunk
2. **Connection management**: more TCP connections means more goroutine scheduling and context switching
3. **Collect phase**: aggregating results from 8 servers takes ~2x longer than from 2 servers

On a real cluster with network latency and separate physical machines, we'd expect the breaking point to shift higher, since each server has dedicated CPU/memory resources.

### 3. Proposed Improvements

- **Streaming tasks without waiting for acks**: currently the client waits for a `LogResult` ack per task before sending the next one (to the same server). Pipelining — sending multiple tasks before reading acks — would increase throughput significantly.
- **Adaptive chunk sizing**: smaller chunks (100 lines) improve load balancing but increase overhead; larger chunks (10,000 lines) reduce overhead but risk uneven distribution. An adaptive scheme could tune chunk size based on server response times.
- **Compression**: compressing log line batches before transmission would reduce network bandwidth usage, especially on real cluster networks.
- **Work stealing**: instead of static round-robin, let idle servers pull tasks from a shared queue, which handles heterogeneous server performance better.
- **Connection pooling**: reuse TCP connections across multiple analysis runs rather than establishing new connections each time.

---

## File Transfer System (Lab 3)

### Server

```bash
./bin/server <port> [download-dir]
```

### Client

```bash
./bin/client host:port put /path/to/file
./bin/client host:port get filename [destination-dir]
```

All control messages use Protocol Buffers with 8-byte length-framed TCP. File data is sent as raw byte streams. Both PUT and GET verify integrity via MD5 checksums.
