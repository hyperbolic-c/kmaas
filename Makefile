.PHONY: test test-race cover vet build clean

test:
	go test -v ./...

test-race:
	go test -race -v ./...

cover:
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

vet:
	go vet ./...

build:
	go build -o bin/maas-controller ./cmd/maas-controller
	go build -o bin/maas-manager ./cmd/maas-manager

clean:
	rm -rf bin coverage.out
