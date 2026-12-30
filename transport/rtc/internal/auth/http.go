package auth

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	// bounds how much of an upstream error body is echoed back in the returned
	// error
	statusBodyLimit = 4096
	// bounds a JSON success body
	successBodyLimit = 8 << 20
)

// sends req on client and decodes a JSON success body into T
func DoJSON[T any](client *http.Client, req *http.Request, sentinel error) (T, error) {
	var out T
	resp, err := client.Do(req)
	if err != nil {
		return out, fmt.Errorf("do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("status: %w", protect.StatusError(sentinel, resp, statusBodyLimit))
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, successBodyLimit)).Decode(&out); err != nil {
		return out, fmt.Errorf("decode response: %w", err)
	}
	return out, nil
}

// sends req on client and discards the success body
func Do(client *http.Client, req *http.Request, sentinel error) error {
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status: %w", protect.StatusError(sentinel, resp, statusBodyLimit))
	}
	return nil
}
