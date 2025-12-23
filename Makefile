.PHONY: proto build test benchmark clean

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/kvstore.proto

build:
	go build -o bin/server ./cmd/server

test:
	go test -v ./...

benchmark:
	go test -bench=. -benchmem ./...

clean:
	rm -rf bin/ data/ *.db

