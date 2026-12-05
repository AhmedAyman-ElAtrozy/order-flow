// Package paymentclient is the Orchestrator's HTTP client for the Payment Adapter
// (contracts/http.md section 3). It sends exactly the contract's JSON, the
// service token and the order's correlationId, with a 3 s deadline per call.
//
// It classifies answers and decides nothing: a timeout, a connection error or a
// 5xx is UNKNOWN (never FAILED, rule 11); a 4xx is a bug or a misconfiguration
// on our side (Rejected), also never a decline.
package paymentclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// Config of the client.
type Config struct {
	BaseURL      string        // PAYMENT_ADAPTER_URL, e.g. http://payment-adapter:8080
	ServiceToken string        // PAYMENT_SERVICE_TOKEN; never logged
	Timeout      time.Duration // PAYMENT_TIMEOUT, default 3s (rule 11)
}

// Client calls the adapter. Safe for concurrent use.
type Client struct {
	cfg  Config
	http *http.Client
}

// New returns a client with its own connection pool.
func New(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 3 * time.Second
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	tr := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: cfg.Timeout, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       60 * time.Second,
		ResponseHeaderTimeout: cfg.Timeout,
	}
	return &Client{cfg: cfg, http: &http.Client{Transport: tr}}
}

// CreateRequest is the POST /payments body, field for field (contracts/http.md).
type CreateRequest struct {
	AttemptID   string `json:"attemptId"`
	OrderID     string `json:"orderId"`
	AmountMinor int64  `json:"amountMinor"`
	Currency    string `json:"currency"`
	CallbackURL string `json:"callbackUrl"`
}

// Status is the payment status the adapter reports.
type Status string

const (
	StatusPending   Status = "PENDING"
	StatusConfirmed Status = "CONFIRMED"
	StatusFailed    Status = "FAILED"
)

// ErrUnknown: no usable answer (timeout, connection error, 5xx, malformed 200).
// The payment may or may not exist; the outcome is UNKNOWN, never FAILED.
var ErrUnknown = errors.New("payment outcome unknown")

// ErrNotFound: GET /payments/{attemptId} answered 404: no payment was ever
// created for the attempt, so a POST with the same attemptId is safe.
var ErrNotFound = errors.New("payment not found")

// RejectedError: the adapter answered 4xx. This is our bug or misconfiguration
// (bad request, wrong token, attemptId reused with other money fields), never a
// decline.
type RejectedError struct {
	Status int
	Code   string // the adapter's error code, e.g. ATTEMPT_CONFLICT
}

func (e *RejectedError) Error() string {
	return fmt.Sprintf("payment adapter rejected the request: %d %s", e.Status, e.Code)
}

// Create sends POST /payments. It returns the reported status, or an error that
// wraps ErrUnknown, or a *RejectedError. One call, no retry: the caller reuses
// the same attemptId when it tries again.
func (c *Client) Create(ctx context.Context, req CreateRequest, correlationID string) (Status, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return "", fmt.Errorf("encode payment request: %w", err)
	}
	var out struct {
		AttemptID string `json:"attemptId"`
		Status    Status `json:"status"`
	}
	if err := c.do(ctx, http.MethodPost, "/payments", body, correlationID, &out); err != nil {
		return "", err
	}
	if out.AttemptID != req.AttemptID || !validStatus(out.Status) {
		return "", fmt.Errorf("%w: unexpected answer (attemptId match %t, status %q)", ErrUnknown, out.AttemptID == req.AttemptID, out.Status)
	}
	return out.Status, nil
}

// Payment is the GET /payments/{attemptId} body.
type Payment struct {
	AttemptID   string    `json:"attemptId"`
	OrderID     string    `json:"orderId"`
	Status      Status    `json:"status"`
	AmountMinor int64     `json:"amountMinor"`
	Currency    string    `json:"currency"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

// Get sends GET /payments/{attemptId}, which never charges (rule 11).
func (c *Client) Get(ctx context.Context, attemptID, correlationID string) (Payment, error) {
	var p Payment
	if err := c.do(ctx, http.MethodGet, "/payments/"+attemptID, nil, correlationID, &p); err != nil {
		return Payment{}, err
	}
	if p.AttemptID != attemptID || !validStatus(p.Status) {
		return Payment{}, fmt.Errorf("%w: unexpected answer for GET (status %q)", ErrUnknown, p.Status)
	}
	return p, nil
}

func (c *Client) do(ctx context.Context, method, path string, body []byte, correlationID string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	hreq, err := http.NewRequestWithContext(ctx, method, c.cfg.BaseURL+path, rd)
	if err != nil {
		return fmt.Errorf("build payment request: %w", err)
	}
	if body != nil {
		hreq.Header.Set("Content-Type", "application/json")
	}
	hreq.Header.Set("X-Service-Token", c.cfg.ServiceToken)
	hreq.Header.Set("X-Correlation-Id", correlationID)
	resp, err := c.http.Do(hreq)
	if err != nil {
		// The error text never contains the token (it is a header, not the URL).
		return fmt.Errorf("%w: %s %s: %v", ErrUnknown, method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return fmt.Errorf("%w: read answer: %v", ErrUnknown, err)
	}
	switch {
	case resp.StatusCode == http.StatusOK:
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("%w: malformed 200 body", ErrUnknown)
		}
		return nil
	case resp.StatusCode == http.StatusNotFound && method == http.MethodGet:
		return ErrNotFound
	case resp.StatusCode >= 500:
		return fmt.Errorf("%w: adapter answered %d", ErrUnknown, resp.StatusCode)
	case resp.StatusCode >= 400:
		var e struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &e)
		return &RejectedError{Status: resp.StatusCode, Code: e.Error}
	default:
		return fmt.Errorf("%w: adapter answered %d", ErrUnknown, resp.StatusCode)
	}
}

func validStatus(s Status) bool {
	return s == StatusPending || s == StatusConfirmed || s == StatusFailed
}
