// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package azcosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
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

	// Callback concurrency is bounded internally by the Rust driver's K poller permits; there
	// must be no public MaxConcurrentHandlers knob on ChangeFeedProcessorOptions.
	_, hasMaxConcurrent := reflect.TypeOf(ChangeFeedProcessorOptions{}).FieldByName("MaxConcurrentHandlers")
	require.False(t, hasMaxConcurrent, "MaxConcurrentHandlers must not be exposed on ChangeFeedProcessorOptions")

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
			name:    "negative lease acquire interval",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", LeaseAcquireInterval: -time.Second}).WithCustomLeaseStore(store),
			message: "lease acquire interval",
		},
		{
			name:    "negative min scale count",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", MinScaleCount: -1}).WithCustomLeaseStore(store),
			message: "min scale count",
		},
		{
			name:    "negative max scale count",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", MaxScaleCount: -1}).WithCustomLeaseStore(store),
			message: "max scale count",
		},
		{
			name:    "min scale count exceeds max scale count",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", MinScaleCount: 4, MaxScaleCount: 2}).WithCustomLeaseStore(store),
			message: "min scale count must not exceed max scale count",
		},
		{
			name:    "negative max leases to acquire per cycle",
			handler: noop,
			options: (&ChangeFeedProcessorOptions{WorkloadName: "w", WorkerName: "i", MaxLeasesToAcquirePerCycle: -1}).WithCustomLeaseStore(store),
			message: "max leases to acquire per cycle",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proc, err := container.NewChangeFeedProcessor(tt.handler, tt.options)
			require.Nil(t, proc)
			require.ErrorContains(t, err, tt.message)
		})
	}

	// WithCustomLeaseStore replaces LeaseContainer cleanly and keeps multi-worker fields at zero
	// defaults (which map to -1 driver defaults).
	opts := (&ChangeFeedProcessorOptions{
		WorkloadName:   "orders",
		WorkerName:     "worker-1",
		LeaseContainer: leaseContainer,
	}).WithCustomLeaseStore(store)
	require.Nil(t, opts.LeaseContainer)
	require.Equal(t, store, opts.LeaseStore)

	proc, err := container.NewChangeFeedProcessor(noop, opts)
	require.NoError(t, err)
	require.Equal(t, ChangeFeedModeLatestVersion, proc.req.feedMode)
	require.Equal(t, NewChangeFeedStartFromNow(), proc.req.startFrom)
	require.Zero(t, proc.req.leaseAcquireInterval)
	require.Zero(t, proc.req.minScaleCount)
	require.Zero(t, proc.req.maxScaleCount)
	require.Zero(t, proc.req.maxLeasesToAcquirePerCycle)

	// Explicit multi-worker options pass validation (including MinScaleCount == MaxScaleCount and
	// MinScaleCount > 0 with unlimited MaxScaleCount == 0).
	mwOpts := (&ChangeFeedProcessorOptions{
		WorkloadName:               "orders",
		WorkerName:                 "worker-2",
		LeaseAcquireInterval:       2 * time.Second,
		MinScaleCount:              2,
		MaxScaleCount:              4,
		MaxLeasesToAcquirePerCycle: 3,
	}).WithCustomLeaseStore(store)
	mwProc, err := container.NewChangeFeedProcessor(noop, mwOpts)
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, mwProc.req.leaseAcquireInterval)
	require.Equal(t, int32(2), mwProc.req.minScaleCount)
	require.Equal(t, int32(4), mwProc.req.maxScaleCount)
	require.Equal(t, int32(3), mwProc.req.maxLeasesToAcquirePerCycle)

	unlimitedMaxOpts := (&ChangeFeedProcessorOptions{
		WorkloadName:  "orders",
		WorkerName:    "worker-3",
		MinScaleCount: 3,
	}).WithCustomLeaseStore(store)
	_, err = container.NewChangeFeedProcessor(noop, unlimitedMaxOpts)
	require.NoError(t, err)
}

// fakeCFPBackend drives ChangeFeedProcessor against a real InMemoryLeaseStore to validate
// Start -> ingest -> HandleChanges -> error/panic replay -> Stop -> Restart without replay
// purely in Go (independent of cgo/emulator availability). It enforces single-in-flight-per-lease
// checkout just like Rust's PollQueue + BatchAckHandle.
type fakeCFPBackend struct {
	store       ChangeFeedLeaseStore
	workloadKey string
	leaseID     string
	feed        *fakeInMemoryFeed

	mu       sync.Mutex
	stopped  bool
	inFlight bool
	wakeCh   chan struct{}
	availCh  chan struct{}
	token    string
	cursor   int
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

func (b *fakeCFPBackend) signalAvailable() {
	select {
	case b.availCh <- struct{}{}:
	default:
	}
}

func (b *fakeCFPBackend) nextBatch(ctx context.Context) (*changeFeedBatch, bool, error) {
	for {
		b.mu.Lock()
		if b.stopped {
			b.mu.Unlock()
			return nil, false, nil
		}
		if !b.inFlight {
			offset := b.cursor
			items := b.feed.sliceFrom(offset)
			if len(items) > 0 {
				nextCursor := offset + len(items)
				b.inFlight = true
				b.mu.Unlock()
				var doneOnce sync.Once
				return &changeFeedBatch{
					leaseToken: b.leaseID,
					items:      items,
					ack: func(ackCtx context.Context, _ time.Duration) error {
						var ackErr error
						doneOnce.Do(func() {
							b.mu.Lock()
							defer func() {
								b.inFlight = false
								b.mu.Unlock()
								b.signalAvailable()
							}()
							raw, _ := json.Marshal(fakeLeasePayload{Cursor: nextCursor})
							res, err := b.store.Replace(ackCtx, b.workloadKey, b.leaseID, b.token, raw)
							if err != nil {
								ackErr = err
								return
							}
							if res.Kind != ConditionalOutcomeApplied {
								ackErr = fmt.Errorf("unexpected replace outcome: %d", res.Kind)
								return
							}
							b.token = res.Value
							b.cursor = nextCursor
						})
						return ackErr
					},
					abandon: func(string) {
						doneOnce.Do(func() {
							b.mu.Lock()
							b.inFlight = false
							b.mu.Unlock()
							b.signalAvailable()
						})
					},
				}, true, nil
			}
		}
		wake := b.wakeCh
		avail := b.availCh
		b.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-wake:
			return nil, false, nil
		case <-avail:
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
				availCh:     make(chan struct{}, 1),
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

type fakeMultiLeaseBatch struct {
	leaseToken string
	items      []json.RawMessage
}

type fakeMultiLeaseBackend struct {
	mu        sync.Mutex
	stopped   bool
	queue     []fakeMultiLeaseBatch
	inFlight  map[string]bool
	acked     atomic.Int32
	abandoned atomic.Int32
	notifyCh  chan struct{}
	stopCh    chan struct{}
}

func newFakeMultiLeaseBackend(initial ...fakeMultiLeaseBatch) *fakeMultiLeaseBackend {
	b := &fakeMultiLeaseBackend{
		queue:    append([]fakeMultiLeaseBatch(nil), initial...),
		inFlight: make(map[string]bool),
		notifyCh: make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
	}
	return b
}

func (b *fakeMultiLeaseBackend) enqueue(batch fakeMultiLeaseBatch) {
	b.mu.Lock()
	b.queue = append(b.queue, batch)
	b.mu.Unlock()
	b.signal()
}

func (b *fakeMultiLeaseBackend) signal() {
	select {
	case b.notifyCh <- struct{}{}:
	default:
	}
}

func (b *fakeMultiLeaseBackend) inFlightCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.inFlight)
}

func (b *fakeMultiLeaseBackend) start(context.Context) error {
	return nil
}

func (b *fakeMultiLeaseBackend) nextBatch(ctx context.Context) (*changeFeedBatch, bool, error) {
	for {
		b.mu.Lock()
		if b.stopped {
			b.mu.Unlock()
			return nil, false, nil
		}
		for i, item := range b.queue {
			if b.inFlight[item.leaseToken] {
				continue
			}
			b.queue = append(b.queue[:i], b.queue[i+1:]...)
			b.inFlight[item.leaseToken] = true
			leaseToken := item.leaseToken
			b.mu.Unlock()

			var once sync.Once
			return &changeFeedBatch{
				leaseToken: leaseToken,
				items:      item.items,
				ack: func(context.Context, time.Duration) error {
					once.Do(func() {
						b.acked.Add(1)
						b.mu.Lock()
						delete(b.inFlight, leaseToken)
						b.mu.Unlock()
						b.signal()
					})
					return nil
				},
				abandon: func(string) {
					once.Do(func() {
						b.abandoned.Add(1)
						b.mu.Lock()
						delete(b.inFlight, leaseToken)
						b.mu.Unlock()
						b.signal()
					})
				},
			}, true, nil
		}
		b.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-b.stopCh:
			return nil, false, nil
		case <-b.notifyCh:
		}
	}
}

func (b *fakeMultiLeaseBackend) stop(context.Context) error {
	b.mu.Lock()
	if !b.stopped {
		b.stopped = true
		close(b.stopCh)
	}
	b.mu.Unlock()
	return nil
}

func (b *fakeMultiLeaseBackend) close() error {
	return b.stop(context.Background())
}

// TestChangeFeedProcessorConcurrentDispatchAndStopAbandons proves that the single pull goroutine
// dispatches distinct leases concurrently without any fixed Go worker pool (2-party barrier across
// distinct leases) and that Stop cancels in-flight callbacks, joins them before returning, and
// abandons (never acks) cancelled batches without leaking ack handles or permits.
func TestChangeFeedProcessorConcurrentDispatchAndStopAbandons(t *testing.T) {
	for _, returnNilOnCancel := range []bool{true, false} {
		t.Run(fmt.Sprintf("returnNilOnCancel=%t", returnNilOnCancel), func(t *testing.T) {
			container := newTestContainer(t)
			backend := newFakeMultiLeaseBackend(
				fakeMultiLeaseBatch{leaseToken: "00-7F", items: []json.RawMessage{json.RawMessage(`{"id":"a1"}`)}},
				fakeMultiLeaseBatch{leaseToken: "80-FF", items: []json.RawMessage{json.RawMessage(`{"id":"b1"}`)}},
			)

			var activeCallbacks atomic.Int32
			phase1Entered := make(chan string, 2)
			phase1Release := make(chan struct{})
			phase2Entered := make(chan struct{}, 1)
			var phase atomic.Int32
			phase.Store(1)

			handler := func(ctx context.Context, leaseToken string, _ []json.RawMessage) error {
				activeCallbacks.Add(1)
				defer activeCallbacks.Add(-1)

				if phase.Load() == 1 {
					phase1Entered <- leaseToken
					select {
					case <-phase1Release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}

				select {
				case phase2Entered <- struct{}{}:
				default:
				}
				<-ctx.Done()
				if returnNilOnCancel {
					return nil
				}
				return ctx.Err()
			}

			proc, err := container.NewChangeFeedProcessor(
				handler,
				(&ChangeFeedProcessorOptions{
					WorkloadName: "concurrent-poc",
					WorkerName:   "worker-1",
				}).WithCustomLeaseStore(NewInMemoryLeaseStore()),
			)
			require.NoError(t, err)
			proc.openBackend = func(context.Context, *changeFeedProcessorRequest) (changeFeedProcessorBackend, error) {
				return backend, nil
			}

			require.NoError(t, proc.Start(t.Context()))

			// Wait for BOTH distinct leases to enter the handler simultaneously; sequential
			// dispatch would deadlock here.
			seenLeases := map[string]bool{}
			for range 2 {
				select {
				case lease := <-phase1Entered:
					seenLeases[lease] = true
				case <-time.After(3 * time.Second):
					_ = proc.Close()
					t.Fatal("timed out waiting for concurrent execution across two distinct leases")
				}
			}
			require.True(t, seenLeases["00-7F"] && seenLeases["80-FF"], "both distinct leases must run concurrently")
			require.Equal(t, int32(2), activeCallbacks.Load())
			close(phase1Release)

			require.Eventually(t, func() bool {
				return backend.acked.Load() == 2 && backend.inFlightCount() == 0
			}, 3*time.Second, 5*time.Millisecond)
			require.Zero(t, backend.abandoned.Load())

			// Phase 2: start a long-running callback, then call Stop. Stop must cancel runCtx,
			// wait for the callback to finish, and abandon (never ack) the cancelled batch.
			phase.Store(2)
			backend.enqueue(fakeMultiLeaseBatch{
				leaseToken: "00-7F",
				items:      []json.RawMessage{json.RawMessage(`{"id":"a2"}`)},
			})
			select {
			case <-phase2Entered:
			case <-time.After(3 * time.Second):
				_ = proc.Close()
				t.Fatal("timed out waiting for phase 2 callback to start")
			}

			require.NoError(t, proc.Stop(t.Context()))
			require.Zero(t, activeCallbacks.Load(), "zero Go callbacks may remain running after Stop returns")
			require.Equal(t, int32(2), backend.acked.Load(), "cancelled in-flight batch must never be acked")
			require.Equal(t, int32(1), backend.abandoned.Load(), "cancelled in-flight batch must be abandoned")
			require.Zero(t, backend.inFlightCount(), "cancelled batch must release its permit / ack handle")
		})
	}
}
