package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"procanchorage/graph"
	"procanchorage/lifecycle/local"
	"procanchorage/state"
)

func (app application) inspect(ctx context.Context, args []string) error {
	flags := app.flags("inspect", "Trace one service generation through retained v1 receipts, listener and process evidence.")
	opts := bindConnection(flags)
	name := flags.String("service", "", "managed service name")
	generation := flags.Uint64("generation", 0, "specific generation or omit to select the latest")
	offline := flags.Bool("offline", false, "read the persisted v1 document directly")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	if !graph.ValidName(*name) {
		return fmt.Errorf("%w: valid --service is required", errUsage)
	}
	if *offline {
		snapshot, err := state.Read(opts.directory)
		if err != nil {
			return err
		}
		report, present := state.Inspect(snapshot, *name, *generation, time.Now())
		if !present {
			return errors.New("no declaration or retained receipts for that service generation")
		}
		return app.write(report)
	}
	result, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (any, error) {
		return client.Inspect(ctx, *name, *generation)
	})
	return output(app, result, err)
}

type watchOptions struct {
	service string
	cursor  uint64
	count   int
	page    int
	every   time.Duration
}

type watchRecord struct {
	Kind    string         `json:"kind"`
	After   uint64         `json:"after"`
	First   uint64         `json:"first_available,omitempty"`
	Receipt *state.Receipt `json:"receipt,omitempty"`
}

func (app application) watch(ctx context.Context, args []string) error {
	flags := app.flags("watch", "Emit retained and live receipt observations as JSON lines.")
	opts := bindConnection(flags)
	flags.Set("timeout", "1h")
	after := flags.Uint64("after", 0, "resume after the given global receipt sequence")
	service := flags.String("service", "", "filter observations by managed service name")
	count := flags.Int("count", 0, "exit after this many matching receipts, or zero to follow")
	page := flags.Int("page", 64, "maximum receipts per fetch")
	every := flags.Duration("interval", 100*time.Millisecond, "delay between polls when there is no backlog")
	if err := parseFlags(flags, args); err != nil {
		return ignoreHelp(err)
	}
	switch {
	case *service != "" && !graph.ValidName(*service):
		return fmt.Errorf("%w: invalid service name", errUsage)
	case *every < 20*time.Millisecond || *every > 5*time.Second:
		return fmt.Errorf("%w: watch interval must be between 20ms and 5s", errUsage)
	case *count < 0:
		return fmt.Errorf("%w: count must be nonnegative", errUsage)
	case *page < 1 || *page > state.MaxHistoryQuery:
		return fmt.Errorf("%w: page must be in [1, %d]", errUsage, state.MaxHistoryQuery)
	}
	options := watchOptions{service: *service, cursor: *after, count: *count, page: *page, every: *every}
	_, err := withClient(ctx, opts, func(ctx context.Context, client *local.Client) (int, error) {
		writer := json.NewEncoder(app.out)
		return watchReceipts(ctx, client, options, writer.Encode)
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

type eventSource interface {
	Events(context.Context, state.HistoryQuery) (state.HistoryPage, error)
}

func watchReceipts(ctx context.Context, source eventSource, options watchOptions, emit func(any) error) (int, error) {
	var sent int
	for {
		if err := ctx.Err(); err != nil {
			return sent, err
		}
		query := state.HistoryQuery{Service: options.service, After: options.cursor, Limit: options.page}
		page, err := source.Events(ctx, query)
		if err != nil {
			return sent, fmt.Errorf("read receipts after %d: %w", options.cursor, err)
		}
		if page.Truncated {
			restart := page.FirstAvailable - 1
			if err := emit(watchRecord{Kind: "retention-gap", After: restart, First: page.FirstAvailable}); err != nil {
				return sent, err
			}
			options.cursor = restart
		}
		for _, receipt := range page.Receipts {
			if receipt.Seq <= options.cursor {
				return sent, errors.New("server returned unordered receipt sequences")
			}
			if err := emit(watchRecord{Kind: "receipt", After: receipt.Seq, Receipt: &receipt}); err != nil {
				return sent, err
			}
			options.cursor = receipt.Seq
			sent++
			if options.count != 0 && sent == options.count {
				return sent, nil
			}
		}
		if page.More && len(page.Receipts) == 0 {
			return sent, errors.New("server returned an empty page with remaining receipts")
		}
		options.cursor = max(options.cursor, page.Next)
		if !page.More {
			if err := pauseWatch(ctx, options.every); err != nil {
				return sent, err
			}
		}
	}
}

func pauseWatch(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
