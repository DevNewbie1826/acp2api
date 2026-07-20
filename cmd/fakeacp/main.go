package main

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	server := newServer(os.Stdout)
	decoder := json.NewDecoder(os.Stdin)

	for {
		var request request
		if err := decoder.Decode(&request); err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			logger.Error("decode request", "error", err)
			return
		}
		server.handle(request)
	}
}
