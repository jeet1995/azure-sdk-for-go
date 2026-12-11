// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package azcosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ChangeFeedCheckpointPolicy controls when accepted change-feed progress flushes to the lease
// store. The zero value selects the driver's default deferred checkpoint policy.
type ChangeFeedCheckpointPolicy struct {
	kind        uint8
	maxInterval time.Duration
}

const (
	checkpointPolicyDefault  uint8 = 0
	checkpointPolicyEager    uint8 = 1
	checkpointPolicyDeferred uint8 = 2
)

// NewChangeFeedCheckpointPolicyEager flushes checkpoints to the lease store on every accepted
// batch.
func NewChangeFeedCheckpointPolicyEager() ChangeFeedCheckpointPolicy {
	return ChangeFeedCheckpointPolicy{kind: checkpointPolicyEager}
}

// NewChangeFeedCheckpointPolicyDeferred keeps accepted checkpoints in memory and flushes on first
// checkpoint, after maxInterval elapses monotonically, and atomically on Stop.
func NewChangeFeedCheckpointPolicyDeferred(maxInterval time.Duration) ChangeFeedCheckpointPolicy {
	return ChangeFeedCheckpointPolicy{
		kind:        checkpointPolicyDeferred,
		maxInterval: maxInterval,
	}
}

// ChangeFeedHandler processes one non-empty batch of raw JSON change-feed items for a lease.
// Returning a nil error acknowledges the batch; returning a non-nil error (or panicking) abandons
// the batch so the processor replays it from the last committed checkpoint.
type ChangeFeedHandler func(ctx context.Context, leaseToken string, items []json.RawMessage) error

// ChangeFeedProcessorOptions configures a [ChangeFeedProcessor].
type ChangeFeedProcessorOptions struct {
	// WorkloadName identifies the logical workload shared by workers processing the same stream.
	// Required.
	WorkloadName string
	// WorkerName uniquely identifies this worker instance. Required.
	WorkerName string
	// FeedMode selects which changes the processor reads. Zero selects
	// [ChangeFeedModeLatestVersion].
	FeedMode ChangeFeedMode
	// StartFrom selects the initial feed position when a lease has no saved continuation. Zero
	// selects [NewChangeFeedStartFromNow].
	StartFrom ChangeFeedStartFrom
	// CheckpointPolicy controls when accepted progress flushes to the lease store. Zero selects
	// the driver default.
	CheckpointPolicy ChangeFeedCheckpointPolicy
	// LeaseContainer selects the built-in Cosmos DB lease store backed by this container.
	// Mutually exclusive with LeaseStore; exactly one of LeaseContainer or LeaseStore must be set.
	LeaseContainer *ContainerClient
	// LeaseStore selects a custom pluggable lease store hosted in Go. Mutually exclusive with
	// LeaseContainer; set directly or via [ChangeFeedProcessorOptions.WithCustomLeaseStore].
	LeaseStore ChangeFeedLeaseStore
	// FeedPollDelay sets the delay between empty (HTTP 304) feed polls. Zero uses the driver
	// default.
	FeedPollDelay time.Duration
	// LeaseRenewInterval sets the interval between lease heartbeat renewals. Zero uses the driver
	// default.
	LeaseRenewInterval time.Duration
	// LeaseExpirationInterval sets the monotonic lease expiration interval. Zero uses the driver
	// default.
	LeaseExpirationInterval time.Duration
	// MaxItemCount hints the maximum number of items per change-feed page. Zero uses the driver
	// default.
	MaxItemCount int32
	// MaxConcurrentHandlers sets the number of concurrent Go dispatch goroutines pulling batches
	// from the native processor. Zero defaults to 1.
	MaxConcurrentHandlers int
	// ErrorHandler optionally receives non-fatal background dispatch or acknowledgement errors.
	// It must be safe for concurrent calls when MaxConcurrentHandlers > 1.
	ErrorHandler func(error)
}

// WithCustomLeaseStore configures a custom Go-hosted [ChangeFeedLeaseStore], clearing any
// LeaseContainer, and returns the updated options pointer.
func (o *ChangeFeedProcessorOptions) WithCustomLeaseStore(store ChangeFeedLeaseStore) *ChangeFeedProcessorOptions {
	if o == nil {
		o = &ChangeFeedProcessorOptions{}
	}
	o.LeaseContainer = nil
	o.LeaseStore = store
	return o
}

type changeFeedProcessorRequest struct {
	databaseID              string
	containerID             string
	workloadName            string
	workerName              string
	feedMode                ChangeFeedMode
	startFrom               ChangeFeedStartFrom
	checkpointPolicy        ChangeFeedCheckpointPolicy
	leaseContainer          *ContainerClient
	leaseStore              ChangeFeedLeaseStore
	feedPollDelay           time.Duration
	leaseRenewInterval      time.Duration
	leaseExpirationInterval time.Duration
	maxItemCount            int32
	maxConcurrentHandlers   int
	errorHandler            func(error)
}

func newChangeFeedProcessorRequest(container *ContainerClient, handler ChangeFeedHandler, options *ChangeFeedProcessorOptions) (changeFeedProcessorRequest, error) {
	if container == nil || container.database == nil || container.database.client == nil {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: monitored container must not be nil")
	}
	if handler == nil {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: change feed handler must not be nil")
	}
	if options == nil {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: change feed processor options must not be nil")
	}
	if strings.TrimSpace(options.WorkloadName) == "" {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: workload name must not be empty")
	}
	if strings.IndexByte(options.WorkloadName, 0) >= 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: workload name must not contain a NUL byte")
	}
	if strings.TrimSpace(options.WorkerName) == "" {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: worker name must not be empty")
	}
	if strings.IndexByte(options.WorkerName, 0) >= 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: worker name must not contain a NUL byte")
	}
	if options.LeaseContainer == nil && options.LeaseStore == nil {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: either LeaseContainer or LeaseStore must be set")
	}
	if options.LeaseContainer != nil && options.LeaseStore != nil {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: LeaseContainer and LeaseStore are mutually exclusive")
	}
	if options.LeaseContainer != nil && (options.LeaseContainer.database == nil || options.LeaseContainer.database.client == nil) {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: lease container must be initialized from a client")
	}

	mode := options.FeedMode
	switch mode {
	case "":
		mode = ChangeFeedModeLatestVersion
	case ChangeFeedModeLatestVersion, ChangeFeedModeAllVersionsAndDeletes:
	default:
		return changeFeedProcessorRequest{}, errors.New("azcosmos: invalid change feed mode")
	}

	startFrom := options.StartFrom
	switch startFrom.kind {
	case 0:
		startFrom = NewChangeFeedStartFromNow()
	case 1, 2:
	case 3:
		if startFrom.time.Year() < 0 || startFrom.time.Year() > 9999 {
			return changeFeedProcessorRequest{}, errors.New("azcosmos: change feed start time must have an RFC 3339 year")
		}
	default:
		return changeFeedProcessorRequest{}, errors.New("azcosmos: invalid change feed start position")
	}

	switch options.CheckpointPolicy.kind {
	case checkpointPolicyDefault, checkpointPolicyEager:
	case checkpointPolicyDeferred:
		if options.CheckpointPolicy.maxInterval <= 0 {
			return changeFeedProcessorRequest{}, errors.New("azcosmos: deferred checkpoint max interval must be greater than zero")
		}
	default:
		return changeFeedProcessorRequest{}, errors.New("azcosmos: invalid checkpoint policy")
	}

	if options.FeedPollDelay < 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: feed poll delay must not be negative")
	}
	if options.LeaseRenewInterval < 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: lease renew interval must not be negative")
	}
	if options.LeaseExpirationInterval < 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: lease expiration interval must not be negative")
	}
	if options.MaxItemCount < 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: max item count must not be negative")
	}
	if options.MaxConcurrentHandlers < 0 {
		return changeFeedProcessorRequest{}, errors.New("azcosmos: max concurrent handlers must not be negative")
	}
	concurrency := options.MaxConcurrentHandlers
	if concurrency == 0 {
		concurrency = 1
	}

	return changeFeedProcessorRequest{
		databaseID:              container.database.id,
		containerID:             container.id,
		workloadName:            options.WorkloadName,
		workerName:              options.WorkerName,
		feedMode:                mode,
		startFrom:               startFrom,
		checkpointPolicy:        options.CheckpointPolicy,
		leaseContainer:          options.LeaseContainer,
		leaseStore:              options.LeaseStore,
		feedPollDelay:           options.FeedPollDelay,
		leaseRenewInterval:      options.LeaseRenewInterval,
		leaseExpirationInterval: options.LeaseExpirationInterval,
		maxItemCount:            options.MaxItemCount,
		maxConcurrentHandlers:   concurrency,
		errorHandler:            options.ErrorHandler,
	}, nil
}

type changeFeedBatch struct {
	leaseToken string
	items      []json.RawMessage
	ack        func(ctx context.Context, callbackDuration time.Duration) error
	abandon    func(reason string)
}

type changeFeedProcessorBackend interface {
	start(ctx context.Context) error
	nextBatch(ctx context.Context) (*changeFeedBatch, bool, error)
	stop(ctx context.Context) error
	close() error
}

type cfpLifecycleState uint8

const (
	cfpStateStopped cfpLifecycleState = iota
	cfpStateStarting
	cfpStateRunning
	cfpStateStopping
)

// NewChangeFeedProcessor constructs a [ChangeFeedProcessor] for this container.
// Construction validates options locally and performs no I/O; call [ChangeFeedProcessor.Start] to
// begin processing changes and [ChangeFeedProcessor.Stop] or [ChangeFeedProcessor.Close] to shut
// down cleanly.
func (c *ContainerClient) NewChangeFeedProcessor(handler ChangeFeedHandler, options *ChangeFeedProcessorOptions) (*ChangeFeedProcessor, error) {
	req, err := newChangeFeedProcessorRequest(c, handler, options)
	if err != nil {
		return nil, err
	}
	client := c.database.client
	return &ChangeFeedProcessor{
		client:      client,
		req:         req,
		handler:     handler,
		openBackend: client.openChangeFeedProcessor,
	}, nil
}

// ChangeFeedProcessor coordinates distributed change-feed processing over the native Rust driver
// using a pull-based completion queue without reverse FFI callbacks.
//
// Start, Stop, and Close are safe for concurrent use. After Stop returns, Start may be called
// again unless Close has been called.
type ChangeFeedProcessor struct {
	client      *Client
	req         changeFeedProcessorRequest
	handler     ChangeFeedHandler
	openBackend func(ctx context.Context, req *changeFeedProcessorRequest) (changeFeedProcessorBackend, error)

	mu             sync.Mutex
	state          cfpLifecycleState
	closed         bool
	backend        changeFeedProcessorBackend
	dispatchCancel context.CancelFunc
	workersDone    chan struct{}
	stoppingDone   chan struct{}
	stopErr        error
}

// Start bootstraps the workload, starts native lease coordination and feed polling, and launches
// MaxConcurrentHandlers Go dispatch goroutines. Calling Start on an already-running processor is a
// no-op.
func (p *ChangeFeedProcessor) Start(ctx context.Context) error {
	if ctx == nil {
		return errors.New("azcosmos: context must not be nil")
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return &Error{Code: CodeClientClosed, Message: "azcosmos: change feed processor is closed"}
	}
	switch p.state {
	case cfpStateRunning:
		p.mu.Unlock()
		return nil
	case cfpStateStarting, cfpStateStopping:
		p.mu.Unlock()
		return &Error{Code: CodeClientError, Message: "azcosmos: change feed processor transition is already in progress"}
	}
	p.state = cfpStateStarting
	p.mu.Unlock()

	resetStopped := func() {
		p.mu.Lock()
		if p.state == cfpStateStarting {
			p.state = cfpStateStopped
		}
		p.mu.Unlock()
	}

	release, err := p.acquireClients()
	if err != nil {
		resetStopped()
		return err
	}
	defer release()

	if err := ctx.Err(); err != nil {
		resetStopped()
		return err
	}

	backend, err := p.openBackend(ctx, &p.req)
	if err != nil {
		resetStopped()
		return err
	}

	if err := backend.start(ctx); err != nil {
		_ = backend.close()
		resetStopped()
		return err
	}

	dispatchCtx, dispatchCancel := context.WithCancel(context.Background())
	workersDone := make(chan struct{})

	p.mu.Lock()
	if p.closed {
		p.state = cfpStateStopped
		p.mu.Unlock()
		dispatchCancel()
		_ = backend.stop(context.Background())
		_ = backend.close()
		return &Error{Code: CodeClientClosed, Message: "azcosmos: change feed processor is closed"}
	}
	p.backend = backend
	p.dispatchCancel = dispatchCancel
	p.workersDone = workersDone
	p.state = cfpStateRunning
	p.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(p.req.maxConcurrentHandlers)
	for range p.req.maxConcurrentHandlers {
		go func() {
			defer wg.Done()
			p.runWorker(dispatchCtx, backend)
		}()
	}
	go func() {
		wg.Wait()
		close(workersDone)
	}()
	return nil
}

// Stop cancels dispatch, flushes and releases leases via the native processor, waits for worker
// goroutines to finish, and releases native processor resources. Calling Stop on an already-stopped
// processor is a no-op.
func (p *ChangeFeedProcessor) Stop(ctx context.Context) error {
	if ctx == nil {
		return errors.New("azcosmos: context must not be nil")
	}

	p.mu.Lock()
	switch p.state {
	case cfpStateStopped:
		p.mu.Unlock()
		return nil
	case cfpStateStarting:
		p.mu.Unlock()
		return &Error{Code: CodeClientError, Message: "azcosmos: cannot stop change feed processor while start is in progress"}
	case cfpStateStopping:
		done := p.stoppingDone
		p.mu.Unlock()
		select {
		case <-done:
			p.mu.Lock()
			err := p.stopErr
			p.mu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	backend := p.backend
	dispatchCancel := p.dispatchCancel
	workersDone := p.workersDone
	stoppingDone := make(chan struct{})
	p.state = cfpStateStopping
	p.stoppingDone = stoppingDone
	p.stopErr = nil
	p.mu.Unlock()

	// Cancel handler context and wait-side dispatch first so blocked nextBatch pulls wake up and
	// handlers observing ctx.Done return promptly.
	if dispatchCancel != nil {
		dispatchCancel()
	}

	// Stop the native runtime before closing its lease-store bridge so Rust's lease actors can
	// flush deferred checkpoints and release leases while the bridge is still servicing ops.
	var stopErr error
	if backend != nil {
		stopErr = backend.stop(ctx)
	}

	if workersDone != nil {
		<-workersDone
	}

	if backend != nil {
		if closeErr := backend.close(); closeErr != nil && stopErr == nil {
			stopErr = closeErr
		}
	}

	p.mu.Lock()
	p.backend = nil
	p.dispatchCancel = nil
	p.workersDone = nil
	p.state = cfpStateStopped
	p.stopErr = stopErr
	close(stoppingDone)
	p.mu.Unlock()

	return stopErr
}

// Close stops the processor if it is running and permanently prevents future Start calls. Close is
// idempotent and safe for concurrent use.
func (p *ChangeFeedProcessor) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()

	return p.Stop(context.Background())
}

func (p *ChangeFeedProcessor) acquireClients() (func(), error) {
	releaseMonitored, err := p.client.acquire()
	if err != nil {
		return nil, err
	}
	if p.req.leaseContainer == nil || p.req.leaseContainer.database.client == p.client {
		return releaseMonitored, nil
	}
	releaseLease, err := p.req.leaseContainer.database.client.acquire()
	if err != nil {
		releaseMonitored()
		return nil, err
	}
	return func() {
		releaseLease()
		releaseMonitored()
	}, nil
}

func (p *ChangeFeedProcessor) runWorker(ctx context.Context, backend changeFeedProcessorBackend) {
	for {
		batch, ok, err := backend.nextBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var cosmosErr *Error
			if errors.As(err, &cosmosErr) && cosmosErr.Code == CodeClientClosed {
				return
			}
			p.reportError(err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		if !ok || batch == nil {
			return
		}
		p.processBatch(ctx, batch)
	}
}

func (p *ChangeFeedProcessor) processBatch(ctx context.Context, batch *changeFeedBatch) {
	started := time.Now()
	handlerErr := p.invokeHandler(ctx, batch.leaseToken, batch.items)
	elapsed := time.Since(started)
	if handlerErr != nil {
		if batch.abandon != nil {
			batch.abandon(handlerErr.Error())
		}
		return
	}
	if batch.ack != nil {
		// Use a background context so a batch whose handler already succeeded is still acknowledged
		// and releases its native permit even if Stop was initiated concurrently.
		if err := batch.ack(context.Background(), elapsed); err != nil {
			p.reportError(err)
		}
	}
}

func (p *ChangeFeedProcessor) invokeHandler(ctx context.Context, leaseToken string, items []json.RawMessage) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("azcosmos: change feed handler panicked: %v", r)
		}
	}()
	return p.handler(ctx, leaseToken, items)
}

func (p *ChangeFeedProcessor) reportError(err error) {
	if p.req.errorHandler != nil && err != nil {
		p.req.errorHandler(err)
	}
}
