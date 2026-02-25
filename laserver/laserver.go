package main

import (
	"file-transfer/messages"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

type LogAnalyzer struct {
	mu           sync.Mutex
	levelCounts  map[string]uint64
	sourceCounts map[string]uint64
	totalLines   uint64
}

func NewLogAnalyzer() *LogAnalyzer {
	return &LogAnalyzer{
		levelCounts:  make(map[string]uint64),
		sourceCounts: make(map[string]uint64),
	}
}

// parseLine parses a single log line and extracts the level and source.
// Expected format: "timestamp [LEVEL] source: message"
func parseLine(line string) (level string, source string) {
	// Extract log level: look for [LEVEL]
	start := strings.Index(line, "[")
	end := strings.Index(line, "]")
	if start >= 0 && end > start {
		level = strings.TrimSpace(line[start+1 : end])
	} else {
		level = "UNKNOWN"
	}

	// Extract source: text after "] " and before ":"
	rest := ""
	if end >= 0 && end+1 < len(line) {
		rest = strings.TrimSpace(line[end+1:])
	}
	colonIdx := strings.Index(rest, ":")
	if colonIdx > 0 {
		source = strings.TrimSpace(rest[:colonIdx])
	} else if rest != "" {
		source = rest
	} else {
		source = "unknown"
	}

	return level, source
}

func (la *LogAnalyzer) processTask(lines []string) (map[string]uint64, map[string]uint64, uint64) {
	localLevels := make(map[string]uint64)
	localSources := make(map[string]uint64)
	var count uint64

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		level, source := parseLine(line)
		localLevels[level]++
		localSources[source]++
		count++
	}

	// Merge into global state
	la.mu.Lock()
	for k, v := range localLevels {
		la.levelCounts[k] += v
	}
	for k, v := range localSources {
		la.sourceCounts[k] += v
	}
	la.totalLines += count
	la.mu.Unlock()

	return localLevels, localSources, count
}

func (la *LogAnalyzer) getResults() (map[string]uint64, map[string]uint64, uint64) {
	la.mu.Lock()
	defer la.mu.Unlock()

	levels := make(map[string]uint64, len(la.levelCounts))
	for k, v := range la.levelCounts {
		levels[k] = v
	}
	sources := make(map[string]uint64, len(la.sourceCounts))
	for k, v := range la.sourceCounts {
		sources[k] = v
	}
	return levels, sources, la.totalLines
}

func handleClient(conn net.Conn, analyzer *LogAnalyzer) {
	defer conn.Close()
	handler := messages.NewMessageHandler(conn)
	defer handler.Close()

	log.Printf("Client connected: %s", conn.RemoteAddr())

	for {
		wrapper, err := handler.Receive()
		if err != nil {
			log.Printf("Client disconnected: %s (%v)", conn.RemoteAddr(), err)
			return
		}

		switch msg := wrapper.Msg.(type) {
		case *messages.Wrapper_LogTask:
			task := msg.LogTask
			start := time.Now()

			levelCounts, sourceCounts, totalLines := analyzer.processTask(task.Lines)
			elapsed := time.Since(start)

			log.Printf("Task %d: processed %d lines in %v", task.TaskId, totalLines, elapsed)

			if err := handler.SendLogResult(task.TaskId, levelCounts, sourceCounts, totalLines); err != nil {
				log.Printf("Error sending result for task %d: %v", task.TaskId, err)
				return
			}

		case *messages.Wrapper_ResultReq:
			levels, sources, total := analyzer.getResults()
			log.Printf("Result request: returning %d total lines analyzed", total)

			if err := handler.SendResultResponse(levels, sources, total); err != nil {
				log.Printf("Error sending result response: %v", err)
				return
			}

		default:
			log.Printf("Unknown message type from %s", conn.RemoteAddr())
		}
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <port>\n", os.Args[0])
		os.Exit(1)
	}

	port := os.Args[1]
	analyzer := NewLogAnalyzer()

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", port, err)
	}
	defer listener.Close()

	log.Printf("Log analyzer server listening on port %s", port)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Failed to accept connection: %v", err)
			continue
		}
		go handleClient(conn, analyzer)
	}
}
