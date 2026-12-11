// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package azcosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestChangeFeedProcessorOptionsValidation(t *testing.T) {
	container := newTestContainer(t)
	leaseContainer := newTestContainer(t)
	store := NewInMemoryLeaseStore()
	noop := func(context.Context, string, []json.RawMessage) error { return nil }

	for _, tt := range []struct {
		name    string
		handler ChangeFeedHandler
		options *ChangeFeedProcessorOptions
		message string
	}{
		{
			name:    "nil handler",
			handler: nil,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i"}).WithCustomLeaseStore(store),
			message: "handler must not be nil",
		},
		{
			name:    "nil options",
			handler: noop,
			options: nil,
			message: "options must not be nil",
		},
		{
			name:    "blank workload",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "   ", WorkerName: "i"}).WithCustomLeaseStore(store),
			message: "workload name",
		},
		{
			name:    "blank worker",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: ""}).WithCustomLeaseStore(store),
			message: "worker name",
		},
		{
			name:    "missing lease backend",
			handler: noop,
			options: &ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i"},
			message: "either LeaseContainer or LeaseStore",
		},
		{
			name:    "both lease backends",
			handler: noop,
			options: &ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", LeaseContainer: leaseContainer, LeaseStore: store},
			message: "mutually exclusive",
		},
		{
			name:    "invalid feed mode",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", FeedMode: "bogus"}).WithCustomLeaseStore(store),
			message: "change feed mode",
		},
		{
			name:    "invalid deferred checkpoint interval",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", CheckpointPolicy: NewChangeFeedCheckpointPolicyDeferred(0)}).WithCustomLeaseStore(store),
			message: "deferred checkpoint max interval",
		},
		{
			name:    "negative poll delay",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", FeedPollDelay: -time.Second}).WithCustomLeaseStore(store),
			message: "feed poll delay",
		},
		{
			name:    "negative concurrency",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", MaxConcurrentHandlers: -1}).WithCustomLeaseStore(store),
			message: "max concurrent handlers",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proc, err := container.NewChangeFeedProcessor(tt.handler, tt.options)
			require.Nil(t, proc)
			require.ErrorContains(t, err, tt.message)
		})
	}

	// WithCustomLeaseStore replaces LeaseContainer cleanly and defaults MaxConcurrentHandlers to 1.
	opts := (&ChangeFeedProcessorOptions{
		WorkloadName:   "orders",
		WorkerName:     "worker-1",
		LeaseContainer: leaseContainer,
	}).WithCustomLeaseStore(store)
	require.Nil(t, opts.LeaseContainer)
	require.Equal(t, store, opts.LeaseStore)

	proc, err := container.NewChangeFeedProcessor(noop, opts)
	require.NoError(t, err)
	require.Equal(t, 1, proc.req.maxConcurrentHandlers)
	require.Equal(t, ChangeFeedModeLatestVersion, proc.req.feedMode)
	require.Equal(t, NewChangeFeedStartFromNow(), proc.req.startFrom)
}

// fakeCFPBackend drives ChangeFeedProcessor against a real InMemoryLeaseStore to validate
// Start -> ingest -> HandleChanges -> error/panic replay -> Stop -> Restart without replay
// purely in Go (independent of cgo/emulator availability).
type fakeCFPBackend struct {
	store       ChangeFeedLeaseStore
	workloadKey string
	leaseID     string
	feed        *fakeInMemoryFeed

	mu      sync.Mutex
	stopped bool
	wakeCh  chan struct{}
	token   string
	cursor  int
}

type fakeInMemoryFeed struct {
	mu    sync.Mutex
	items []json.RawMessage
}

func (f *fakeInMemoryFeed) append(item json.RawMessage) {
	f.mu.Lock()
	f.items = append(f.items, item)
	f.mu.Unlock()
}

func (f *fakeInMemoryFeed) sliceFrom(offset int) []json.RawMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	if offset >= len(f.items) {
		return nil
	}
	out := make([]json.RawMessage, len(f.items)-offset)
	copy(out, f.items[offset:])
	return out
}

type fakeLeasePayload struct {
	Cursor int `json:"cursor"`
}

func (b *fakeCFPBackend) start(ctx context.Context) error {
	if err := b.store.Validate(ctx); err != nil {
		return err
	}
	rec, err := b.store.Read(ctx, b.workloadKey, b.leaseID)
	if err != nil {
		return err
	}
	if rec == nil {
		raw, _ := json.Marshal(fakeLeasePayload{Cursor: 0})
		out, err := b.store.Create(ctx, b.workloadKey, b.leaseID, raw)
		if err != nil {
			return err
		}
		if !out.Applied {
			return errors.New("expected lease creation to succeed")
		}
		b.token = out.ConcurrencyToken
		b.cursor = 0
	} else {
		var p fakeLeasePayload
		if err := json.Unmarshal(rec.Payload, &p); err != nil {
			return err
		}
		b.token = rec.ConcurrencyToken
		b.cursor = p.Cursor
	}
	return nil
}

func (b *fakeCFPBackend) nextBatch(ctx context.Context) (*changeFeedBatch, bool, error) {
	for {
		b.mu.Lock()
		if b.stopped {
			b.mu.Unlock()
			return nil, false, nil
		}
		offset := b.cursor
		items := b.feed.sliceFrom(offset)
		if len(items) > 0 {
			nextCursor := offset + len(items)
			b.mu.Unlock()
			return &changeFeedBatch{
				leaseToken: b.leaseID,
				items:      items,
				ack: func(ackCtx context.Context, _ time.Duration) error {
					b.mu.Lock()
					defer b.mu.Unlock()
					raw, _ := json.Marshal(fakeLeasePayload{Cursor: nextCursor})
					res, err := b.store.Replace(ackCtx, b.workloadKey, b.leaseID, b.token, raw)
					if err != nil {
						return err
					}
					if res.Kind != ConditionalOutcomeApplied {
						return fmt.Errorf("unexpected replace outcome: %d", res.Kind)
					}
					b.token = res.Value
					b.cursor = nextCursor
					return nil
				},
				abandon: func(string) {},
			}, true, nil
		}
		wake := b.wakeCh
		b.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-wake:
			return nil, false, nil
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (b *fakeCFPBackend) stop(context.Context) error {
	b.mu.Lock()
	if !b.stopped {
		b.stopped = true
		close(b.wakeCh)
	}
	b.mu.Unlock()
	return nil
}

func (b *fakeCFPBackend) close() error {
	return b.stop(context.Background())
}

func TestChangeFeedProcessorReplayAndRestartWithInMemoryLeaseStore(t *testing.T) {
	container := newTestContainer(t)
	store := NewInMemoryLeaseStore()
	feed := &fakeInMemoryFeed{}
	feed.append(json.RawMessage(`{"id":"doc-1"}`))
	feed.append(json.RawMessage(`{"id":"doc-2"}`))

	var attempts atomic.Int32
	var mu sync.Mutex
	var processed []string
	batchDone := make(chan struct{}, 4)

	handler := func(_ context.Context, leaseToken string, items []json.RawMessage) error {
		require.Equal(t, "00-FF", leaseToken)
		attempt := attempts.Add(1)
		switch attempt {
		case 1:
			return errors.New("transient handler failure")
		case 2:
			panic("simulated handler panic")
		default:
			mu.Lock()
			for _, raw := range items {
				var doc struct {
					ID string `json:"id"`
				}
				require.NoError(t, json.Unmarshal(raw, &doc))
				processed = append(processed, doc.ID)
			}
			mu.Unlock()
			batchDone <- struct{}{}
			return nil
		}
	}

	opts := (&ChangeFeedProcessorOptions{
		WorkloadName:     "poc-orders",
		WorkerName:       "worker-a",
		CheckpointPolicy: NewChangeFeedCheckpointPolicyEager(),
	}).WithCustomLeaseStore(store)

	newProc := func(workerName string) *ChangeFeedProcessor {
		o := *opts
		o.WorkerName = workerName
		proc, err := container.NewChangeFeedProcessor(handler, &o)
		require.NoError(t, err)
		proc.openBackend = func(_ context.Context, req *changeFeedProcessorRequest) (changeFeedProcessorBackend, error) {
			return &fakeCFPBackend{
				store:       req.leaseStore,
				workloadKey: req.workloadName,
				leaseID:     "00-FF",
				feed:        feed,
				wakeCh:      make(chan struct{}),
			}, nil
		}
		return proc
	}

	proc := newProc("worker-a")
	require.NoError(t, proc.Start(t.Context()))
	// Idempotent Start while running.
	require.NoError(t, proc.Start(t.Context()))

	select {
	case <-batchDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch processing after error and panic replays")
	}

	require.GreaterOrEqual(t, attempts.Load(), int32(3))
	require.NoError(t, proc.Stop(t.Context()))
	// Idempotent Stop.
	require.NoError(t, proc.Stop(t.Context()))

	mu.Lock()
	require.Equal(t, []string{"doc-1", "doc-2"}, processed)
	mu.Unlock()

	// Verify checkpoint persisted in InMemoryLeaseStore.
	rec, err := store.Read(t.Context(), "poc-orders", "00-FF")
	require.NoError(t, err)
	require.NotNil(t, rec)

	// Ingest a new item and restart a fresh processor sharing the same InMemoryLeaseStore.
	// Previously committed items must NOT be replayed.
	feed.append(json.RawMessage(`{"id":"doc-3"}`))
	restarted := newProc("worker-b")
	require.NoError(t, restarted.Start(t.Context()))

	select {
	case <-batchDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for doc-3 after restart")
	}
	require.NoError(t, restarted.Close())
	// Closed processor rejects future Start calls.
	err = restarted.Start(t.Context())
	var cosmosErr *Error
	require.ErrorAs(t, err, &cosmosErr)
	require.Equal(t, CodeClientClosed, cosmosErr.Code)

	mu.Lock()
	require.Equal(t, []string{"doc-1", "doc-2", "doc-3"}, processed)
	mu.Unlock()
}

func TestChangeFeedProcessorClosedClientRejected(t *testing.T) {
	container := newTestContainer(t)
	require.NoError(t, container.database.client.Close())

	proc, err := container.NewChangeFeedProcessor(
		func(context.Context, string, []json.RawMessage) error { return nil },
		(&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i"}).WithCustomLeaseStore(NewInMemoryLeaseStore()),
	)
	require.NoError(t, err)

	err = proc.Start(t.Context())
	var cosmosErr *Error
	require.ErrorAs(t, err, &cosmosErr)
	require.Equal(t, CodeClientClosed, cosmosErr.Code)
}
