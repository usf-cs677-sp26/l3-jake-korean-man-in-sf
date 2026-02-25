
all: bin/client bin/server bin/laclient bin/laserver

proto:
	cd proto && bash build.sh

bin/client: client/client.go messages/message_handler.go messages/messages.pb.go util/util.go
	go build -o bin/client client/client.go

bin/server: server/server.go messages/message_handler.go messages/messages.pb.go util/util.go
	go build -o bin/server server/server.go

bin/laclient: laclient/laclient.go messages/message_handler.go messages/messages.pb.go
	go build -o bin/laclient laclient/laclient.go

bin/laserver: laserver/laserver.go messages/message_handler.go messages/messages.pb.go
	go build -o bin/laserver laserver/laserver.go

clean:
	rm -rf bin/{client,server,laclient,laserver}