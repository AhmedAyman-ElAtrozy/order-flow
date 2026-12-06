// Package consumer consumes orderflow.inventory.v1 (Task 15, ADR-032): it
// validates each record, sends poison to the DLQ, skips unknown types, and
// hands known events to the store in ONE transaction (inbox, saga transition,
// history, outbox) before committing the Kafka offset (rule 4).
package consumer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// Event types this consumer understands (version 1).
const (
	TypeInventoryReserved = "InventoryReserved"
	TypeInventoryRejected = "InventoryRejected"
	TypeInventoryReleased = "InventoryReleased"

	producerInventory = "inventory"
)

// DLQ reasons (header x-dlq-reason, contracts/topics.md).
const (
	ReasonNotJSON         = "NOT_JSON"
	ReasonEnvelopeInvalid = "ENVELOPE_INVALID"
	ReasonDataInvalid     = "DATA_INVALID"
	ReasonKeyMismatch     = "KEY_MISMATCH"
	// ReasonHandlerFailed: a valid envelope whose handler failed permanently, after bounded retries.
	ReasonHandlerFailed = "HANDLER_FAILED"
)

var (
	uuidRE  = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	typeRE  = regexp.MustCompile(`^[A-Z][A-Za-z0-9]{2,63}$`)
	utcRE   = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z$`)
	skuRE   = regexp.MustCompile(`^[A-Z0-9][A-Z0-9-]{1,63}$`)
	reasons = map[string]bool{"OUT_OF_STOCK": true, "UNKNOWN_SKU": true, "INVALID_QUANTITY": true}
)

// Poison is a record that retrying can never fix. Reason becomes x-dlq-reason.
type Poison struct {
	Reason string
	Msg    string
}

func (p *Poison) Error() string { return p.Reason + ": " + p.Msg }

// Envelope is a structurally valid envelope (contracts/events.md).
type Envelope struct {
	EventID       string
	Type          string
	Version       int
	OrderID       string
	CorrelationID string
	CausationID   string
	Producer      string
	Data          json.RawMessage

	// From InventoryRejected data.
	RejectReason string
}

// Known reports whether this consumer handles the (type, version).
func (e Envelope) Known() bool {
	return e.Version == 1 && (e.Type == TypeInventoryReserved || e.Type == TypeInventoryRejected || e.Type == TypeInventoryReleased)
}

// Parse validates a record (mirroring contracts/schemas). The envelope must be
// valid even for an unknown type; data is checked for known types only.
// Unknown fields are ignored (tolerant reader, ADR-030).
func Parse(key, value []byte) (Envelope, *Poison) {
	if !utf8.Valid(value) {
		return Envelope{}, &Poison{ReasonNotJSON, "value is not valid UTF-8"}
	}
	var root map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(value))
	if err := dec.Decode(&root); err != nil || root == nil {
		return Envelope{}, &Poison{ReasonNotJSON, "value is not a JSON object"}
	}
	if dec.More() {
		return Envelope{}, &Poison{ReasonNotJSON, "trailing data after the JSON object"}
	}

	var e Envelope
	var p *Poison
	str := func(f string) string {
		if p != nil {
			return ""
		}
		var s string
		raw, ok := root[f]
		if !ok || json.Unmarshal(raw, &s) != nil {
			p = &Poison{ReasonEnvelopeInvalid, f + " is required and must be a string"}
		}
		return s
	}
	id := func(f string) string {
		s := str(f)
		if p == nil && !uuidRE.MatchString(s) {
			p = &Poison{ReasonEnvelopeInvalid, f + " must be a UUID"}
		}
		return strings.ToLower(s)
	}
	e.EventID = id("eventId")
	e.Type = str("type")
	if p == nil && !typeRE.MatchString(e.Type) {
		p = &Poison{ReasonEnvelopeInvalid, "type is not a PascalCase event name"}
	}
	if p == nil {
		var n json.Number
		d := json.NewDecoder(bytes.NewReader(root["version"]))
		d.UseNumber()
		if err := d.Decode(&n); err != nil || strings.ContainsAny(n.String(), ".eE") {
			p = &Poison{ReasonEnvelopeInvalid, "version must be an integer >= 1"}
		} else if v, err := n.Int64(); err != nil || v < 1 || v > 1<<31 {
			p = &Poison{ReasonEnvelopeInvalid, "version must be an integer >= 1"}
		} else {
			e.Version = int(v)
		}
	}
	occurred := str("occurredAt")
	if p == nil {
		if !utcRE.MatchString(occurred) {
			p = &Poison{ReasonEnvelopeInvalid, "occurredAt must be ISO-8601 UTC ending in Z"}
		} else if _, err := time.Parse(time.RFC3339Nano, occurred); err != nil {
			p = &Poison{ReasonEnvelopeInvalid, "occurredAt is not a valid date-time"}
		}
	}
	e.OrderID = id("orderId")
	e.CorrelationID = id("correlationId")
	e.CausationID = id("causationId")
	e.Producer = str("producer")
	if p == nil && e.Producer != "inventory" && e.Producer != "order-orchestrator" {
		p = &Poison{ReasonEnvelopeInvalid, "producer must be order-orchestrator or inventory"}
	}
	if p == nil {
		e.Data = root["data"]
		if len(bytes.TrimSpace(e.Data)) == 0 || bytes.TrimSpace(e.Data)[0] != '{' {
			p = &Poison{ReasonEnvelopeInvalid, "data must be an object"}
		}
	}
	if p != nil {
		return Envelope{}, p
	}
	if !strings.EqualFold(string(key), e.OrderID) {
		return Envelope{}, &Poison{ReasonKeyMismatch, "record key does not equal the envelope orderId"}
	}
	if e.Known() {
		if e.Producer != producerInventory {
			return Envelope{}, &Poison{ReasonDataInvalid, e.Type + " must come from inventory"}
		}
		if p := validateData(&e); p != nil {
			return Envelope{}, p
		}
	}
	return e, nil
}

func validateData(e *Envelope) *Poison {
	switch e.Type {
	case TypeInventoryReserved:
		var d struct {
			Items []map[string]json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal(e.Data, &d); err != nil || len(d.Items) < 1 || len(d.Items) > 50 {
			return &Poison{ReasonDataInvalid, "items must be an array of 1 to 50 lines"}
		}
		for _, it := range d.Items {
			var sku string
			if json.Unmarshal(it["sku"], &sku) != nil || !skuRE.MatchString(sku) {
				return &Poison{ReasonDataInvalid, "item sku must match ^[A-Z0-9][A-Z0-9-]{1,63}$"}
			}
			var q json.Number
			dd := json.NewDecoder(bytes.NewReader(it["quantity"]))
			dd.UseNumber()
			if dd.Decode(&q) != nil || strings.ContainsAny(q.String(), ".eE") {
				return &Poison{ReasonDataInvalid, "item quantity must be an integer 1 to 1000"}
			}
			if v, err := q.Int64(); err != nil || v < 1 || v > 1000 {
				return &Poison{ReasonDataInvalid, "item quantity must be an integer 1 to 1000"}
			}
		}
	case TypeInventoryRejected:
		var d struct {
			Reason string `json:"reason"`
			SKU    string `json:"sku"`
		}
		if err := json.Unmarshal(e.Data, &d); err != nil || !reasons[d.Reason] {
			return &Poison{ReasonDataInvalid, "reason must be OUT_OF_STOCK, UNKNOWN_SKU or INVALID_QUANTITY"}
		}
		if !skuRE.MatchString(d.SKU) {
			return &Poison{ReasonDataInvalid, "sku must match ^[A-Z0-9][A-Z0-9-]{1,63}$"}
		}
		e.RejectReason = d.Reason
	case TypeInventoryReleased:
		// data is {}: nothing required (tolerant reader).
	default:
		return &Poison{ReasonDataInvalid, fmt.Sprintf("not a known type %q", e.Type)}
	}
	return nil
}

// PeekIDs extracts orderId and correlationId for log lines about a record
// that may be broken. It never fails ("-" when unknown).
func PeekIDs(value []byte) (orderID, correlationID string) {
	var v struct {
		OrderID       string `json:"orderId"`
		CorrelationID string `json:"correlationId"`
	}
	_ = json.Unmarshal(value, &v)
	orderID, correlationID = v.OrderID, v.CorrelationID
	if orderID == "" {
		orderID = "-"
	}
	if correlationID == "" {
		correlationID = "-"
	}
	return orderID, correlationID
}
