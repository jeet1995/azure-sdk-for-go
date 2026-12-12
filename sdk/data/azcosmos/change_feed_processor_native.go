// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//go:build cgo && ((darwin && !ios && arm64) || (linux && !android && amd64))

// cSpell:ignore gocritic

package azcosmos

/*
#include <stdlib.h>
#include "azurecosmosdriver.h"
*/
import "C"

import (
	"context"
	"sync"
	"time"
	"unsafe"
)

type nativeChangeFeedProcessor struct {
	owner       *nativeDriver
	leaseOwner  *nativeDriver
	leaseBridge *nativeLeaseStoreBridge

	mu        sync.Mutex
	handle    *C.cosmos_cfp_t
	closeOnce sync.Once
}

func (c *Client) openChangeFeedProcessor(ctx context.Context, req *changeFeedProcessorRequest) (changeFeedProcessorBackend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	monitoredDriver, err := c.driver.ensureDriver(ctx)
	if err != nil {
		return nil, err
	}
	monitoredContainer, err := c.driver.submitResolveContainer(ctx, monitoredDriver, req.databaseID, req.containerID)
	if err != nil {
		return nil, err
	}
	defer C.cosmos_container_ref_free(monitoredContainer)

	cfg, releaseCfg := buildNativeCFPConfig(req)
	defer releaseCfg()

	var (
		cfpHandle   *C.cosmos_cfp_t
		richErr     *C.cosmos_error_t
		status      C.cosmos_status_code_t
		leaseOwner  *nativeDriver
		leaseBridge *nativeLeaseStoreBridge
	)

	if req.leaseStore != nil {
		nativeStore := C.cosmos_cfp_lease_store_create()
		if nativeStore == nil {
			return nil, &Error{
				Code:    CodeClientError,
				Message: "azcosmos: creating native pluggable lease store",
			}
		}
		status = C.cosmos_cfp_create_with_lease_store(
			monitoredDriver,
			monitoredContainer,
			nativeStore,
			&cfg,
			&cfpHandle,
			&richErr,
		) //nolint:gocritic // dupSubExpr targets cgo-generated code.
		if err := statusError(status, richErr, "creating change feed processor"); err != nil {
			C.cosmos_cfp_lease_store_free(nativeStore)
			return nil, err
		}
		leaseBridge = newNativeLeaseStoreBridge(c.driver, nativeStore, req.leaseStore, req.errorHandler)
	} else {
		leaseClient := req.leaseContainer.database.client
		leaseDriver, err := leaseClient.driver.ensureDriver(ctx)
		if err != nil {
			return nil, err
		}
		leaseContainerRef, err := leaseClient.driver.submitResolveContainer(ctx, leaseDriver, req.leaseContainer.database.id, req.leaseContainer.id)
		if err != nil {
			return nil, err
		}
		defer C.cosmos_container_ref_free(leaseContainerRef)

		status = C.cosmos_cfp_create(
			monitoredDriver,
			monitoredContainer,
			leaseDriver,
			leaseContainerRef,
			&cfg,
			&cfpHandle,
			&richErr,
		) //nolint:gocritic // dupSubExpr targets cgo-generated code.
		if err := statusError(status, richErr, "creating change feed processor"); err != nil {
			return nil, err
		}
		if leaseClient.driver != c.driver {
			leaseOwner = leaseClient.driver
		}
	}

	if cfpHandle == nil {
		if leaseBridge != nil {
			leaseBridge.close()
		}
		return nil, &Error{
			Code:    CodeClientError,
			Message: "azcosmos: creating change feed processor returned no handle",
		}
	}

	proc := &nativeChangeFeedProcessor{
		owner:       c.driver,
		leaseOwner:  leaseOwner,
		leaseBridge: leaseBridge,
		handle:      cfpHandle,
	}
	if err := proc.register(); err != nil {
		_ = proc.close()
		return nil, err
	}
	return proc, nil
}

func (p *nativeChangeFeedProcessor) register() error {
	p.owner.mu.Lock()
	if p.owner.closed {
		p.owner.mu.Unlock()
		return errClientClosed()
	}
	if p.owner.cfps == nil {
		p.owner.cfps = make(map[*nativeChangeFeedProcessor]struct{})
	}
	p.owner.cfps[p] = struct{}{}
	p.owner.mu.Unlock()

	if p.leaseOwner != nil {
		p.leaseOwner.mu.Lock()
		if p.leaseOwner.closed {
			p.leaseOwner.mu.Unlock()
			p.unregister()
			return errClientClosed()
		}
		if p.leaseOwner.cfps == nil {
			p.leaseOwner.cfps = make(map[*nativeChangeFeedProcessor]struct{})
		}
		p.leaseOwner.cfps[p] = struct{}{}
		p.leaseOwner.mu.Unlock()
	}
	return nil
}

func (p *nativeChangeFeedProcessor) unregister() {
	if p.owner != nil {
		p.owner.mu.Lock()
		delete(p.owner.cfps, p)
		p.owner.mu.Unlock()
	}
	if p.leaseOwner != nil {
		p.leaseOwner.mu.Lock()
		delete(p.leaseOwner.cfps, p)
		p.leaseOwner.mu.Unlock()
	}
}

func (p *nativeChangeFeedProcessor) isClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.handle == nil
}

func (p *nativeChangeFeedProcessor) start(ctx context.Context) error {
	if p.isClosed() {
		return errClientClosed()
	}
	result, err := p.owner.awaitCompletion(ctx, "starting the change feed processor",
		func(queue *C.cosmos_completion_queue_t, cookie C.intptr_t, preError *C.cosmos_status_code_t) *C.cosmos_operation_handle_t {
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.handle == nil {
				*preError = C.cosmos_status_code_t(C.COSMOS_SUB_STATUS_CLIENT_FFI_OPERATION_CANCELLED)
				return nil
			}
			return C.cosmos_cfp_start(p.handle, queue, cookie, preError)
		})
	if err != nil {
		return err
	}
	defer result.release()
	return result.err
}

func (p *nativeChangeFeedProcessor) nextBatch(ctx context.Context) (*changeFeedBatch, bool, error) {
	if p.isClosed() {
		return nil, false, errClientClosed()
	}
	result, err := p.owner.awaitCompletion(ctx, "fetching the next change feed batch",
		func(queue *C.cosmos_completion_queue_t, cookie C.intptr_t, preError *C.cosmos_status_code_t) *C.cosmos_operation_handle_t {
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.handle == nil {
				*preError = C.cosmos_status_code_t(C.COSMOS_SUB_STATUS_CLIENT_FFI_OPERATION_CANCELLED)
				return nil
			}
			return C.cosmos_cfp_next_batch(p.handle, queue, cookie, preError)
		})
	if err != nil {
		return nil, false, err
	}
	if result.err != nil {
		result.release()
		return nil, false, result.err
	}
	if result.cfpBatch == nil {
		result.release()
		return nil, false, nil
	}

	batchPayload := result.cfpBatch
	ackHandle := batchPayload.ack
	batchPayload.ack = nil
	result.release()

	if ackHandle == nil {
		return nil, false, &Error{
			Code:    CodeClientError,
			Message: "azcosmos: change feed batch completion carried no ack handle",
		}
	}

	var ackOnce sync.Once
	return &changeFeedBatch{
		leaseToken: batchPayload.leaseToken,
		items:      batchPayload.items,
		ack: func(ackCtx context.Context, callbackDuration time.Duration) error {
			var ackErr error
			ackOnce.Do(func() {
				ms := uint64(max(int64(0), callbackDuration.Milliseconds()))
				submitted := false
				ackRes, err := p.owner.awaitCompletion(ackCtx, "acknowledging the change feed batch",
					func(queue *C.cosmos_completion_queue_t, cookie C.intptr_t, preError *C.cosmos_status_code_t) *C.cosmos_operation_handle_t {
						submitted = true
						return C.cosmos_cfp_batch_ack(ackHandle, C.uint64_t(ms), queue, cookie, preError)
					})
				if !submitted {
					// If ackCtx was already cancelled before submit ran, abandon the handle so
					// its native poller permit is never leaked.
					_ = C.cosmos_cfp_batch_abandon(ackHandle, C.cosmos_string_view_t{})
				}
				if err != nil {
					ackErr = err
					return
				}
				defer ackRes.release()
				ackErr = ackRes.err
			})
			return ackErr
		},
		abandon: func(reason string) {
			ackOnce.Do(func() {
				var cReason C.cosmos_string_view_t
				var alloc unsafe.Pointer
				if reason != "" {
					cReason, alloc = toNativeString(reason)
					defer C.free(alloc)
				}
				_ = C.cosmos_cfp_batch_abandon(ackHandle, cReason)
			})
		},
	}, true, nil
}

func (p *nativeChangeFeedProcessor) stop(ctx context.Context) error {
	if p.isClosed() {
		return nil
	}
	result, err := p.owner.awaitCompletion(ctx, "stopping the change feed processor",
		func(queue *C.cosmos_completion_queue_t, cookie C.intptr_t, preError *C.cosmos_status_code_t) *C.cosmos_operation_handle_t {
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.handle == nil {
				*preError = C.cosmos_status_code_t(C.COSMOS_SUB_STATUS_CLIENT_FFI_OPERATION_CANCELLED)
				return nil
			}
			return C.cosmos_cfp_stop(p.handle, queue, cookie, preError)
		})
	if err != nil {
		return err
	}
	defer result.release()
	return result.err
}

func (p *nativeChangeFeedProcessor) close() error {
	p.closeOnce.Do(func() {
		p.unregister()

		p.mu.Lock()
		handle := p.handle
		p.handle = nil
		p.mu.Unlock()

		// Free the native processor before closing the lease-store bridge so Rust cancels any
		// in-flight next_batch pulls and releases its reference to FfiLeaseStore cleanly.
		C.cosmos_cfp_free(handle)

		if p.leaseBridge != nil {
			p.leaseBridge.close()
		}
	})
	return nil
}

// buildNativeCFPConfig translates validated Go options into a borrowed C.cosmos_cfp_config_t.
// The returned release function frees every temporary C string allocation.
func buildNativeCFPConfig(req *changeFeedProcessorRequest) (C.cosmos_cfp_config_t, func()) {
	cfg := C.cosmos_cfp_config_default()
	var allocations []unsafe.Pointer

	workload, workloadAlloc := toNativeString(req.workloadName)
	allocations = append(allocations, workloadAlloc)
	cfg.workload_name = workload

	worker, workerAlloc := toNativeString(req.workerName)
	allocations = append(allocations, workerAlloc)
	cfg.worker_name = worker

	if req.feedMode == ChangeFeedModeAllVersionsAndDeletes {
		cfg.feed_mode = C.COSMOS_CFP_FEED_MODE_ALL_VERSIONS_AND_DELETES
	} else {
		cfg.feed_mode = C.COSMOS_CFP_FEED_MODE_LATEST_VERSION
	}

	switch req.checkpointPolicy.kind {
	case checkpointPolicyEager:
		cfg.checkpoint_policy = C.COSMOS_CFP_CHECKPOINT_POLICY_EAGER
	case checkpointPolicyDeferred:
		cfg.checkpoint_policy = C.COSMOS_CFP_CHECKPOINT_POLICY_DEFERRED
		cfg.deferred_checkpoint_interval_ms = C.int64_t(durationMilliseconds(req.checkpointPolicy.maxInterval))
	}

	switch req.startFrom.kind {
	case 1:
		cfg.start_from = C.COSMOS_CFP_START_FROM_BEGINNING
	case 2:
		cfg.start_from = C.COSMOS_CFP_START_FROM_NOW
	case 3:
		cfg.start_from = C.COSMOS_CFP_START_FROM_POINT_IN_TIME
		ts, tsAlloc := toNativeString(req.startFrom.time.Format(time.RFC3339Nano))
		allocations = append(allocations, tsAlloc)
		cfg.start_time = ts
	}

	if req.feedPollDelay > 0 {
		cfg.feed_poll_delay_ms = C.int64_t(durationMilliseconds(req.feedPollDelay))
	}
	if req.leaseRenewInterval > 0 {
		cfg.lease_renew_interval_ms = C.int64_t(durationMilliseconds(req.leaseRenewInterval))
	}
	if req.leaseExpirationInterval > 0 {
		cfg.lease_expiration_interval_ms = C.int64_t(durationMilliseconds(req.leaseExpirationInterval))
	}
	if req.leaseAcquireInterval > 0 {
		cfg.lease_acquire_interval_ms = C.int64_t(durationMilliseconds(req.leaseAcquireInterval))
	}
	if req.minScaleCount > 0 {
		cfg.min_scale_count = C.int32_t(req.minScaleCount)
	}
	if req.maxScaleCount > 0 {
		cfg.max_scale_count = C.int32_t(req.maxScaleCount)
	}
	if req.maxLeasesToAcquirePerCycle > 0 {
		cfg.max_leases_to_acquire_per_cycle = C.int32_t(req.maxLeasesToAcquirePerCycle)
	}
	if req.maxItemCount > 0 {
		cfg.max_item_count = C.int32_t(req.maxItemCount)
	}

	return cfg, func() {
		for i := len(allocations) - 1; i >= 0; i-- {
			C.free(allocations[i])
		}
	}
}

type nativeCFPConfigSnapshot struct {
	workloadName               string
	workerName                 string
	feedMode                   int32
	checkpointPolicy           int32
	deferredIntervalMS         int64
	startFrom                  int32
	startTime                  string
	feedPollDelayMS            int64
	leaseRenewIntervalMS       int64
	leaseExpirationIntervalM   int64
	leaseAcquireIntervalMS     int64
	minScaleCount              int32
	maxScaleCount              int32
	maxLeasesToAcquirePerCycle int32
	maxItemCount               int32
	pollerCount                int32
}

// inspectNativeCFPConfig builds and reads back a native CFP config in Go types for unit tests.
func inspectNativeCFPConfig(req *changeFeedProcessorRequest) nativeCFPConfigSnapshot {
	cfg, release := buildNativeCFPConfig(req)
	defer release()
	return nativeCFPConfigSnapshot{
		workloadName:               fromNativeString(cfg.workload_name),
		workerName:                 fromNativeString(cfg.worker_name),
		feedMode:                   int32(cfg.feed_mode),
		checkpointPolicy:           int32(cfg.checkpoint_policy),
		deferredIntervalMS:         int64(cfg.deferred_checkpoint_interval_ms),
		startFrom:                  int32(cfg.start_from),
		startTime:                  fromNativeString(cfg.start_time),
		feedPollDelayMS:            int64(cfg.feed_poll_delay_ms),
		leaseRenewIntervalMS:       int64(cfg.lease_renew_interval_ms),
		leaseExpirationIntervalM:   int64(cfg.lease_expiration_interval_ms),
		leaseAcquireIntervalMS:     int64(cfg.lease_acquire_interval_ms),
		minScaleCount:              int32(cfg.min_scale_count),
		maxScaleCount:              int32(cfg.max_scale_count),
		maxLeasesToAcquirePerCycle: int32(cfg.max_leases_to_acquire_per_cycle),
		maxItemCount:               int32(cfg.max_item_count),
		pollerCount:                int32(cfg.poller_count),
	}
}
