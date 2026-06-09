BIN_DIR := bin

.PHONY: all build clean fmt lint test run

all: build

build:
	go build -o $(BIN_DIR)/prober ./cmd/

clean:
	rm -rf $(BIN_DIR)

fmt:
	go fmt ./...

vet:
	go vet ./...

tidy:
	go mod tidy

lint:
	golangci-lint run ./...

test:
	go test -v -race -count=1 -coverprofile=coverage.out ./...

run:
	go run ./cmd/
