.PHONY: tidy fmt vet test fix build

tidy:
	go mod tidy
	npm install

fmt:
	gofmt -w $$(git ls-files '*.go')
	npm run format

vet:
	go vet ./...
	npm run check

# The race detector needs cgo (gcc) to be available.
test:
	go test -race -count=1 ./...
	npm run test

fix:
	go fix ./...


build:
	go build -o bin/siglobal ./cmd/siglobal
	npm run build
