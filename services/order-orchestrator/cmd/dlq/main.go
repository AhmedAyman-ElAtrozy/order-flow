// Command dlq lists, shows and replays dead-letter records (scripts/dlq.ps1; Task 28, ADR-047).
// An operator tool, not a service: it only reads Kafka and, on replay, produces the original
// bytes back to the source topic.
//
//	dlq list       [-topic orders|inventory|all] [-n 10]
//	dlq show       -topic orders|inventory -partition P -offset O
//	dlq replay     -topic orders|inventory -partition P -offset O [-force]
//	dlq unreplayed [-topic orders|inventory|all]           (JSON, used by invariant I9)
//
// Brokers: KAFKA_BROKERS (default 127.0.0.1:9092). Output is JSON.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/dlqtool"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "dlq:", err)
		if errors.Is(err, dlqtool.ErrRefused) {
			os.Exit(3)
		}
		os.Exit(1)
	}
}

func dlqTopics(name string) ([]string, error) {
	switch name {
	case "orders":
		return []string{"orderflow.orders.v1.dlq"}, nil
	case "inventory":
		return []string{"orderflow.inventory.v1.dlq"}, nil
	case "all", "":
		return []string{"orderflow.orders.v1.dlq", "orderflow.inventory.v1.dlq"}, nil
	}
	return nil, fmt.Errorf("unknown -topic %q (orders, inventory or all)", name)
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: dlq list|show|replay|unreplayed [flags]")
	}
	cmd := args[0]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	topic := fs.String("topic", "all", "orders, inventory or all")
	partition := fs.Int("partition", -1, "DLQ partition")
	offset := fs.Int64("offset", -1, "DLQ offset")
	n := fs.Int("n", 10, "latest records to show per topic")
	force := fs.Bool("force", false, "replay even an envelope problem")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	brokers := strings.Split(envOr("KAFKA_BROKERS", "127.0.0.1:9092"), ",")
	t, err := dlqtool.New(brokers)
	if err != nil {
		return err
	}
	defer t.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	topics, err := dlqTopics(*topic)
	if err != nil {
		return err
	}

	switch cmd {
	case "list":
		type listing struct {
			Topic  string           `json:"topic"`
			Counts map[int32]int64  `json:"countsByPartition"`
			Total  int64            `json:"total"`
			Latest []dlqtool.Record `json:"latest"`
		}
		var out []listing
		for _, tp := range topics {
			c, err := t.Counts(ctx, tp)
			if err != nil {
				return fmt.Errorf("%s: %w", tp, err)
			}
			var total int64
			for _, v := range c {
				total += v
			}
			latest, err := t.Latest(ctx, tp, *n)
			if err != nil {
				return err
			}
			for i := range latest {
				latest[i].Value = "" // list shows headers only; use show for the bytes
			}
			out = append(out, listing{Topic: tp, Counts: c, Total: total, Latest: latest})
		}
		return emit(out)
	case "show", "replay":
		if len(topics) != 1 || *partition < 0 || *offset < 0 {
			return errors.New("show/replay need -topic orders|inventory -partition P -offset O")
		}
		rec, err := t.Fetch(ctx, topics[0], int32(*partition), *offset)
		if err != nil {
			return err
		}
		if cmd == "show" {
			return emit(rec)
		}
		landed, err := t.Replay(ctx, rec, *force)
		if err != nil {
			return err
		}
		return emit(map[string]any{"replayed": rec.Coordinate(), "to": fmt.Sprintf("%s/%d/%d", landed.Topic, landed.Partition, landed.Offset),
			"key": rec.Key, "reason": rec.Headers["x-dlq-reason"], "forced": *force})
	case "unreplayed":
		var out []dlqtool.Record
		for _, tp := range topics {
			recs, err := t.Unreplayed(ctx, tp)
			if err != nil {
				return err
			}
			for i := range recs {
				recs[i].Value = ""
			}
			out = append(out, recs...)
		}
		if out == nil {
			out = []dlqtool.Record{}
		}
		return emit(out)
	}
	return fmt.Errorf("unknown command %q", cmd)
}

func emit(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
