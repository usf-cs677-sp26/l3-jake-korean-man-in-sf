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
	"syscall"
)

func handleStorage(msgHandler *messages.MessageHandler, request *messages.StorageRequest) {
	log.Println("Attempting to store", request.FileName)

	// Check available disk space
	var stat syscall.Statfs_t
	if err := syscall.Statfs(".", &stat); err != nil {
		msgHandler.SendResponse(false, "Failed to check disk space: "+err.Error())
		return
	}
	availableBytes := stat.Bavail * uint64(stat.Bsize)
	if request.Size > availableBytes {
		msgHandler.SendResponse(false, fmt.Sprintf(
			"Not enough disk space. Need %d bytes, have %d bytes", request.Size, availableBytes))
		return
	}

	// Create file (O_EXCL prevents overwriting existing files)
	file, err := os.OpenFile(request.FileName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0666)
	if err != nil {
		msgHandler.SendResponse(false, err.Error())
		return
	}

	msgHandler.SendResponse(true, "Ready for data")

	hash := md5.New()
	w := io.MultiWriter(file, hash)
	io.CopyN(w, msgHandler, int64(request.Size))
	file.Close()

	serverChecksum := hash.Sum(nil)

	// Compare against the checksum the client sent in the StorageRequest
	if util.VerifyChecksum(serverChecksum, request.Checksum) {
		log.Println("Successfully stored file.")
		msgHandler.SendResponse(true, "File stored successfully")
	} else {
		log.Println("FAILED to store file. Invalid checksum.")
		os.Remove(request.FileName)
		msgHandler.SendResponse(false, "Checksum mismatch; file rejected")
	}
}

func handleRetrieval(msgHandler *messages.MessageHandler, request *messages.RetrievalRequest) {
	log.Println("Attempting to retrieve", request.FileName)

	// Check file exists and get size
	info, err := os.Stat(request.FileName)
	if err != nil {
		msgHandler.SendRetrievalResponse(false, "File not found: "+err.Error(), 0, nil)
		return
	}

	// Pre-compute checksum
	file, err := os.Open(request.FileName)
	if err != nil {
		msgHandler.SendRetrievalResponse(false, "Cannot open file: "+err.Error(), 0, nil)
		return
	}
	hash := md5.New()
	if _, err := io.Copy(hash, file); err != nil {
		file.Close()
		msgHandler.SendRetrievalResponse(false, "Error computing checksum: "+err.Error(), 0, nil)
		return
	}
	file.Close()
	checksum := hash.Sum(nil)

	// Send metadata with checksum
	msgHandler.SendRetrievalResponse(true, "Ready to send", uint64(info.Size()), checksum)

	// Re-open and stream the file
	file, err = os.Open(request.FileName)
	if err != nil {
		log.Println("Error re-opening file for transfer:", err)
		return
	}
	defer file.Close()

	io.CopyN(msgHandler, file, info.Size())
}

func handleClient(msgHandler *messages.MessageHandler) {
	defer msgHandler.Close()

	for {
		wrapper, err := msgHandler.Receive()
		if err != nil {
			log.Println(err)
			return
		}

		switch msg := wrapper.Msg.(type) {
		case *messages.Wrapper_StorageReq:
			handleStorage(msgHandler, msg.StorageReq)
			return
		case *messages.Wrapper_RetrievalReq:
			handleRetrieval(msgHandler, msg.RetrievalReq)
			return
		case nil:
			log.Println("Received an empty message, terminating client")
			return
		default:
			log.Printf("Unexpected message type: %T", msg)
		}
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Printf("Not enough arguments. Usage: %s port [download-dir]\n", os.Args[0])
		os.Exit(1)
	}

	port := os.Args[1]
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalln(err.Error())
		os.Exit(1)
	}
	defer listener.Close()

	dir := "."
	if len(os.Args) >= 3 {
		dir = os.Args[2]
	}

	// Ensure storage directory exists
	if err := os.MkdirAll(dir, 0755); err != nil {
		log.Fatalln(err)
	}
	if err := os.Chdir(dir); err != nil {
		log.Fatalln(err)
	}

	fmt.Println("Listening on port:", port)
	fmt.Println("Download directory:", dir)
	for {
		if conn, err := listener.Accept(); err == nil {
			log.Println("Accepted connection", conn.RemoteAddr())
			handler := messages.NewMessageHandler(conn)
			go handleClient(handler)
		}
	}
}
