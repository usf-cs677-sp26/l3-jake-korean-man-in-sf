# file-transfer

A TCP-based file transfer system using Google Protocol Buffers for control plane communication and raw byte streams for data transfer.

## Prerequisites

- Go 1.19+
- `protoc` (Protocol Buffers compiler)
- `protoc-gen-go`: `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`

## Build

```bash
# Regenerate protobuf code (only needed if .proto changes)
make proto

# Build client and server
make
```

## Usage

### Server

```bash
# Usage: ./bin/server listen-port [download-dir]
./bin/server 9898 ./stuff/
```

- `listen-port`: TCP port to listen on
- `download-dir`: optional directory to store files (default: current directory). Created automatically if it doesn't exist.

### Client

```bash
# Storage (PUT):
./bin/client host:port put /path/to/file.jpg

# Retrieval (GET):
./bin/client host:port get file.jpg [destination-dir]
```

- `host:port`: server address
- `put`: uploads a file to the server (only the base file name is sent)
- `get`: downloads a file from the server
- `destination-dir`: optional directory to save retrieved files (default: current directory)

## Protocol

All control messages are serialized with Protocol Buffers and framed with an 8-byte little-endian length prefix. File data is sent as a raw byte stream.

### PUT Flow

```
Client                              Server
  |-- StorageReq(name,size,chksum)->--|
  |                                   |-- check disk space
  |                                   |-- check file doesn't exist
  |<-------- Response(ok/fail) -------|
  |-- [raw file bytes] ------------->-|
  |                                   |-- compute MD5 & compare
  |<-------- Response(ok/fail) -------|
```

### GET Flow

```
Client                              Server
  |-- RetrievalReq(name) ----------->-|
  |                                   |-- check file exists
  |                                   |-- pre-compute MD5
  |<- RetrievalResp(ok,size,chksum) --|
  |<-------- [raw file bytes] --------|
  |-- compute MD5 & compare           |
```

## Compatibility Notes

The `.proto` file defines the shared wire protocol. Key messages:

- `StorageRequest`: includes `file_name`, `size`, and `checksum` (MD5)
- `RetrievalResponse`: includes `resp`, `size`, and `checksum` (MD5)
- `ChecksumVerification` and its `Wrapper` field are retained for backward compatibility but unused in the current implementation

### Changes made for teammate compatibility

- Added `checksum` field to `StorageRequest` (field 3) so the server can verify file integrity after transfer
- Added `checksum` field to `RetrievalResponse` (field 3) so the client knows the expected checksum before receiving data
- Kept `ChecksumVerification` message in proto for backward compatibility
