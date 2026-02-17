package main

import (
	"crypto/md5"
	"file-transfer/messages"
	"file-transfer/util"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
)

func put(msgHandler *messages.MessageHandler, fileName string) int {
	fmt.Println("PUT", fileName)

	// Check file exists and get size
	info, err := os.Stat(fileName)
	if err != nil {
		log.Println(err)
		return 1
	}

	// Pre-compute MD5 checksum
	file, err := os.Open(fileName)
	if err != nil {
		log.Println(err)
		return 1
	}
	hash := md5.New()
	if _, err := io.Copy(hash, file); err != nil {
		log.Println(err)
		file.Close()
		return 1
	}
	file.Close()
	checksum := hash.Sum(nil)

	// Send storage request with base name, size, and checksum
	baseName := filepath.Base(fileName)
	msgHandler.SendStorageRequest(baseName, uint64(info.Size()), checksum)

	// Wait for server to confirm it is ready
	if ok, _ := msgHandler.ReceiveResponse(); !ok {
		return 1
	}

	// Stream the file data
	file, err = os.Open(fileName)
	if err != nil {
		log.Println(err)
		return 1
	}
	io.CopyN(msgHandler, file, info.Size())
	file.Close()

	// Wait for server's final success/failure response
	if ok, _ := msgHandler.ReceiveResponse(); !ok {
		return 1
	}

	fmt.Println("Storage complete!")
	return 0
}

func get(msgHandler *messages.MessageHandler, fileName string, dir string) int {
	fmt.Println("GET", fileName)

	// Ask the server for the file
	msgHandler.SendRetrievalRequest(fileName)

	// Wait for server's response (includes size and checksum)
	ok, _, size, serverChecksum := msgHandler.ReceiveRetrievalResponse()
	if !ok {
		return 1
	}

	// Create the output file only after server confirmed it exists
	outputPath := filepath.Join(dir, fileName)
	file, err := os.OpenFile(outputPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0666)
	if err != nil {
		log.Println(err)
		return 1
	}

	// Receive file data, computing checksum as we go
	hash := md5.New()
	w := io.MultiWriter(file, hash)
	io.CopyN(w, msgHandler, int64(size))
	file.Close()

	// Verify checksum
	clientChecksum := hash.Sum(nil)
	if util.VerifyChecksum(serverChecksum, clientChecksum) {
		fmt.Println("Successfully retrieved file.")
	} else {
		fmt.Println("FAILED to retrieve file. Checksum mismatch.")
		os.Remove(outputPath)
		return 1
	}

	return 0
}

func main() {
	if len(os.Args) < 4 {
		fmt.Printf("Not enough arguments. Usage: %s server:port put|get file-name [download-dir]\n", os.Args[0])
		os.Exit(1)
	}

	host := os.Args[1]
	conn, err := net.Dial("tcp", host)
	if err != nil {
		log.Fatalln(err.Error())
		return
	}
	msgHandler := messages.NewMessageHandler(conn)
	defer conn.Close()

	action := strings.ToLower(os.Args[2])
	if action != "put" && action != "get" {
		log.Fatalln("Invalid action", action)
	}

	fileName := os.Args[3]

	dir := "."
	if len(os.Args) >= 5 {
		dir = os.Args[4]
	}

	if action == "put" {
		os.Exit(put(msgHandler, fileName))
	} else if action == "get" {
		os.Exit(get(msgHandler, fileName, dir))
	}
}
