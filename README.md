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

Tested on the orion cluster with a 10.9M line log file (~1.6 GB), chunk size = 1000 lines.

| Servers | File Read | Distribute | Collect | Total Time | Throughput |
|---------|-----------|------------|---------|------------|------------|
| 1 (orion01) | 17.3s | 17.4s | 0.9ms | 17.4s | 629K lines/sec |
| 2 (orion01-02) | 13.1s | 13.2s | 1.0ms | 13.3s | 825K lines/sec |
| 4 (orion01-04) | 9.3s | 9.5s | 1.5ms | 9.5s | 1,156K lines/sec |
| 8 (orion01-08) | 9.3s | 9.5s | 1.5ms | 9.5s | 1,155K lines/sec |

### 1. Comparison with Previous Log Analyzer

The single-server distributed version (~629K lines/sec) has higher overhead than a purely local in-process log analyzer would, due to protobuf serialization, TCP transmission, and the synchronous send-then-wait-for-ack pattern per chunk. However, scaling to 4 servers brings throughput to ~1.16M lines/sec (1.8x speedup) because the client sends to all servers in parallel via separate goroutines, effectively overlapping network I/O and server-side processing.

The key advantage of the distributed approach is **horizontal scalability**: with a 10.9M line log file, we reduced processing time from 17.4s to 9.5s simply by adding more servers. For even larger files, this approach allows scaling across an entire cluster.

### 2. Breaking Point for Scaling Out

On the orion cluster with 10.9M lines, the breaking point is at **4 servers**:

- 1 → 2 servers: **1.3x speedup** (17.4s → 13.3s)
- 2 → 4 servers: **1.4x speedup** (13.3s → 9.5s)
- 4 → 8 servers: **1.0x — no improvement** (9.5s → 9.5s)

At 4+ servers, the bottleneck is the **client-side file I/O**: reading the log file from NFS takes ~9.3s regardless of how many servers are available. The distribute time nearly equals the file read time, meaning we are fully I/O-bound. Adding more servers cannot help because the client cannot produce tasks faster than it can read the file.

Contributing factors:
1. **NFS file read latency**: the log file is read over NFS, which is slower than local disk
2. **Synchronous send-then-ack**: each goroutine waits for a `LogResult` response before sending the next task, adding round-trip latency per chunk
3. **Single-reader bottleneck**: only one goroutine reads the file, so file I/O cannot be parallelized

### 3. Proposed Improvements

- **Streaming tasks without waiting for acks**: currently the client waits for a `LogResult` ack per task before sending the next one (to the same server). Pipelining — sending multiple tasks before reading acks — would increase throughput significantly by overlapping network I/O.
- **Parallel file reading**: split the file into byte-range segments and have multiple goroutines read different portions concurrently, feeding tasks to servers in parallel.
- **Larger chunk sizes**: increasing from 1,000 to 10,000 lines per chunk would reduce the number of round-trips by 10x, lowering per-chunk overhead.
- **Compression**: compressing log line batches before transmission would reduce network bandwidth usage, especially beneficial over NFS.
- **Work stealing**: instead of static round-robin, let idle servers pull tasks from a shared queue, which handles heterogeneous server performance better.
- **Local file caching**: pre-copy the log file to each server's local disk to eliminate NFS read overhead entirely.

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
