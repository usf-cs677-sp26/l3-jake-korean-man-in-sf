package main

import (
	"bufio"
	"file-transfer/messages"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"sync"
	"time"
)

const chunkSize = 1000 // lines per task

type serverConn struct {
	addr    string
	handler *messages.MessageHandler
	conn    net.Conn
}

type benchmarkResult struct {
	fileReadTime    time.Duration
	distributeTime  time.Duration
	collectTime     time.Duration
	totalTime       time.Duration
	totalLines      int
	totalChunks     int
	serverCount     int
}

func connectToServers(addrs []string) ([]*serverConn, error) {
	servers := make([]*serverConn, 0, len(addrs))
	for _, addr := range addrs {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			// Clean up already-established connections
			for _, s := range servers {
				s.handler.Close()
			}
			return nil, fmt.Errorf("failed to connect to %s: %v", addr, err)
		}
		handler := messages.NewMessageHandler(conn)
		servers = append(servers, &serverConn{addr: addr, handler: handler, conn: conn})
		log.Printf("Connected to server: %s", addr)
	}
	return servers, nil
}

func readAndDistribute(filename string, servers []*serverConn) (int, int, time.Duration, time.Duration, error) {
	file, err := os.Open(filename)
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("failed to open log file: %v", err)
	}
	defer file.Close()

	readStart := time.Now()
	scanner := bufio.NewScanner(file)
	// Increase buffer size for very long lines
	scanner.Buffer(make([]byte, 0, 1024*1024), 1024*1024)

	var (
		chunk      []string
		taskID     uint64
		totalLines int
		totalTasks int
		mu         sync.Mutex
		wg         sync.WaitGroup
		sendErr    error
	)

	// Per-server channels for sending tasks
	type taskMsg struct {
		id    uint64
		lines []string
	}
	taskChans := make([]chan taskMsg, len(servers))
	for i := range taskChans {
		taskChans[i] = make(chan taskMsg, 64)
	}

	// Start sender goroutines (one per server)
	for i, srv := range servers {
		wg.Add(1)
		go func(idx int, s *serverConn) {
			defer wg.Done()
			for task := range taskChans[idx] {
				if err := s.handler.SendLogTask(task.id, task.lines); err != nil {
					mu.Lock()
					sendErr = fmt.Errorf("error sending task %d to %s: %v", task.id, s.addr, err)
					mu.Unlock()
					return
				}
				// Read acknowledgment
				wrapper, err := s.handler.Receive()
				if err != nil {
					mu.Lock()
					sendErr = fmt.Errorf("error receiving ack from %s: %v", s.addr, err)
					mu.Unlock()
					return
				}
				if result, ok := wrapper.Msg.(*messages.Wrapper_LogResult); ok {
					log.Printf("Server %s: task %d processed %d lines",
						s.addr, result.LogResult.TaskId, result.LogResult.TotalLines)
				}
			}
		}(i, srv)
	}

	readTime := time.Duration(0)
	distStart := time.Now()

	for scanner.Scan() {
		chunk = append(chunk, scanner.Text())
		totalLines++

		if len(chunk) >= chunkSize {
			readTime = time.Since(readStart)
			serverIdx := int(taskID) % len(servers)
			// Make a copy of the chunk
			lines := make([]string, len(chunk))
			copy(lines, chunk)

			taskChans[serverIdx] <- taskMsg{id: taskID, lines: lines}
			taskID++
			totalTasks++
			chunk = chunk[:0]
		}
	}

	if err := scanner.Err(); err != nil {
		return 0, 0, 0, 0, fmt.Errorf("error reading file: %v", err)
	}

	// Send remaining lines
	if len(chunk) > 0 {
		serverIdx := int(taskID) % len(servers)
		lines := make([]string, len(chunk))
		copy(lines, chunk)
		taskChans[serverIdx] <- taskMsg{id: taskID, lines: lines}
		totalTasks++
	}

	if readTime == 0 {
		readTime = time.Since(readStart)
	}

	// Close channels and wait for senders to finish
	for _, ch := range taskChans {
		close(ch)
	}
	wg.Wait()

	distTime := time.Since(distStart)

	if sendErr != nil {
		return 0, 0, 0, 0, sendErr
	}

	return totalLines, totalTasks, readTime, distTime, nil
}

func collectResults(servers []*serverConn) (map[string]uint64, map[string]uint64, uint64, time.Duration, error) {
	start := time.Now()

	finalLevels := make(map[string]uint64)
	finalSources := make(map[string]uint64)
	var finalTotal uint64

	type result struct {
		levels  map[string]uint64
		sources map[string]uint64
		total   uint64
		err     error
	}

	results := make(chan result, len(servers))

	for _, srv := range servers {
		go func(s *serverConn) {
			if err := s.handler.SendResultRequest(); err != nil {
				results <- result{err: fmt.Errorf("error requesting results from %s: %v", s.addr, err)}
				return
			}

			wrapper, err := s.handler.Receive()
			if err != nil {
				results <- result{err: fmt.Errorf("error receiving results from %s: %v", s.addr, err)}
				return
			}

			resp, ok := wrapper.Msg.(*messages.Wrapper_ResultResp)
			if !ok {
				results <- result{err: fmt.Errorf("unexpected response from %s", s.addr)}
				return
			}

			r := resp.ResultResp
			log.Printf("Server %s: %d total lines", s.addr, r.TotalLines)
			results <- result{levels: r.LevelCounts, sources: r.SourceCounts, total: r.TotalLines}
		}(srv)
	}

	for range servers {
		r := <-results
		if r.err != nil {
			return nil, nil, 0, 0, r.err
		}
		for k, v := range r.levels {
			finalLevels[k] += v
		}
		for k, v := range r.sources {
			finalSources[k] += v
		}
		finalTotal += r.total
	}

	elapsed := time.Since(start)
	return finalLevels, finalSources, finalTotal, elapsed, nil
}

func printResults(levels map[string]uint64, sources map[string]uint64, totalLines uint64, bench benchmarkResult) {
	fmt.Println("=== Log Analysis Results ===")
	fmt.Printf("Total lines analyzed: %d\n\n", totalLines)

	fmt.Println("--- Log Levels ---")
	// Sort levels for consistent output
	levelKeys := make([]string, 0, len(levels))
	for k := range levels {
		levelKeys = append(levelKeys, k)
	}
	sort.Strings(levelKeys)
	for _, k := range levelKeys {
		fmt.Printf("  %-12s %d\n", k, levels[k])
	}

	fmt.Println("\n--- Top Sources ---")
	// Sort sources by count (descending), show top 20
	type kv struct {
		key   string
		value uint64
	}
	sourceList := make([]kv, 0, len(sources))
	for k, v := range sources {
		sourceList = append(sourceList, kv{k, v})
	}
	sort.Slice(sourceList, func(i, j int) bool {
		return sourceList[i].value > sourceList[j].value
	})
	limit := 20
	if len(sourceList) < limit {
		limit = len(sourceList)
	}
	for i := 0; i < limit; i++ {
		fmt.Printf("  %-30s %d\n", sourceList[i].key, sourceList[i].value)
	}
	if len(sourceList) > 20 {
		fmt.Printf("  ... and %d more sources\n", len(sourceList)-20)
	}

	fmt.Println("\n=== Benchmark Results ===")
	fmt.Printf("Servers used:       %d\n", bench.serverCount)
	fmt.Printf("Total lines:        %d\n", bench.totalLines)
	fmt.Printf("Total chunks:       %d (chunk size: %d lines)\n", bench.totalChunks, chunkSize)
	fmt.Printf("File read time:     %v\n", bench.fileReadTime)
	fmt.Printf("Distribute time:    %v\n", bench.distributeTime)
	fmt.Printf("Collect time:       %v\n", bench.collectTime)
	fmt.Printf("Total time:         %v\n", bench.totalTime)
	if bench.totalTime.Seconds() > 0 {
		throughput := float64(bench.totalLines) / bench.totalTime.Seconds()
		fmt.Printf("Throughput:         %.0f lines/sec\n", throughput)
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: %s <logfile> <server1:port> [server2:port ...]\n", os.Args[0])
		os.Exit(1)
	}

	logFile := os.Args[1]
	serverAddrs := os.Args[2:]

	totalStart := time.Now()

	// Connect to all servers
	servers, err := connectToServers(serverAddrs)
	if err != nil {
		log.Fatalf("Connection error: %v", err)
	}
	defer func() {
		for _, s := range servers {
			s.handler.Close()
		}
	}()

	// Read file and distribute tasks
	totalLines, totalChunks, readTime, distTime, err := readAndDistribute(logFile, servers)
	if err != nil {
		log.Fatalf("Distribution error: %v", err)
	}

	// Collect results from all servers
	levels, sources, analyzedLines, collectTime, err := collectResults(servers)
	if err != nil {
		log.Fatalf("Collection error: %v", err)
	}

	totalTime := time.Since(totalStart)

	bench := benchmarkResult{
		fileReadTime:   readTime,
		distributeTime: distTime,
		collectTime:    collectTime,
		totalTime:      totalTime,
		totalLines:     totalLines,
		totalChunks:    totalChunks,
		serverCount:    len(servers),
	}

	printResults(levels, sources, analyzedLines, bench)
}
