// Command healthcheck is the container HEALTHCHECK of the Orchestrator image (Task 32).
//
// The runtime image is distroless (no shell, no curl), so Docker runs this static binary:
//
//	/healthcheck http://127.0.0.1:8080/readyz
//
// It exits 0 when the URL answers 2xx within 2 seconds, 1 otherwise. Wiring only: no business
// logic, no configuration beyond the one argument.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: healthcheck <url>")
		os.Exit(2)
	}
	os.Exit(check(os.Args[1]))
}

func check(url string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		fmt.Fprintln(os.Stderr, "status", res.StatusCode)
		return 1
	}
	return 0
}
