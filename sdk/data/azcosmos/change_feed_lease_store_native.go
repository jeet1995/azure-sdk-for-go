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
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"
	"unsafe"
)

// maxConcurrentLeaseStoreOps bounds how many Go lease-store calls can execute concurrently so
// concurrent Rust lease actors do not head-of-line block one another while keeping goroutines
// bounded.
const maxConcurrentLeaseStoreOps = 16

// nativeLeaseStoreBridge drives a host-polled Rust FfiLeaseStore (`cosmos_cfp_lease_store_t`)
// from Go using the client's existing completion-queue reactor with zero reverse FFI callbacks.
type nativeLeaseStoreBridge struct {
	owner        *nativeDriver
	store        ChangeFeedLeaseStore
	errorHandler func(error)

	mu         sync.Mutex
	handle     *C.cosmos_cfp_lease_store_t
	closed     bool
	pollCtx    context.Context
	pollCancel context.CancelFunc
	opCtx      context.Context
	opCancel   context.CancelFunc
	pollDone   chan struct{}
	opsWG      sync.WaitGroup
	sem        chan struct{}
	closeOnce  sync.Once
}

func newNativeLeaseStoreBridge(
	owner *nativeDriver,
	handle *C.cosmos_cfp_lease_store_t,
	store ChangeFeedLeaseStore,
	errorHandler func(error),
) *nativeLeaseStoreBridge {
	pollCtx, pollCancel := context.WithCancel(context.Background())
	opCtx, opCancel := context.WithCancel(context.Background())
	b := &nativeLeaseStoreBridge{
		owner:        owner,
		store:        store,
		errorHandler: errorHandler,
		handle:       handle,
		pollCtx:      pollCtx,
		pollCancel:   pollCancel,
		opCtx:        opCtx,
		opCancel:     opCancel,
		pollDone:     make(chan struct{}),
		sem:          make(chan struct{}, maxConcurrentLeaseStoreOps),
	}
	go b.run()
	return b
}

func (b *nativeLeaseStoreBridge) run() {
	defer close(b.pollDone)

	for {
		result, err := b.owner.awaitCompletion(b.pollCtx, "polling the pluggable lease store",
			func(queue *C.cosmos_completion_queue_t, cookie C.intptr_t, preError *C.cosmos_status_code_t) *C.cosmos_operation_handle_t {
				b.mu.Lock()
				defer b.mu.Unlock()
				if b.closed || b.handle == nil {
					*preError = C.cosmos_status_code_t(C.COSMOS_SUB_STATUS_CLIENT_FFI_OPERATION_CANCELLED)
					return nil
				}
				return C.cosmos_cfp_lease_store_next_op(b.handle, queue, cookie, preError)
			})
		if err != nil {
			if b.pollCtx.Err() != nil {
				return
			}
			var cosmosErr *Error
			if errors.As(err, &cosmosErr) && cosmosErr.Code == CodeClientClosed {
				return
			}
			if b.errorHandler != nil {
				b.errorHandler(err)
			}
			select {
			case <-b.pollCtx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		if result.err != nil {
			opErr := result.err
			result.release()
			if b.errorHandler != nil {
				b.errorHandler(opErr)
			}
			continue
		}
		if result.cfpLeaseOp == nil {
			// Clean store-closed EOF sentinel from cosmos_cfp_lease_store_next_op.
			result.release()
			return
		}
		op := result.cfpLeaseOp
		result.release()

		select {
		case b.sem <- struct{}{}:
		case <-b.pollCtx.Done():
			return
		}
		b.opsWG.Add(1)
		go func(op *nativeCFPLeaseOp) {
			defer b.opsWG.Done()
			defer func() { <-b.sem }()
			b.executeOp(op)
		}(op)
	}
}

func (b *nativeLeaseStoreBridge) executeOp(op *nativeCFPLeaseOp) {
	ctx := b.opCtx
	var cancel context.CancelFunc
	if op.remainingBudgetMS >= 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(op.remainingBudgetMS)*time.Millisecond)
		defer cancel()
	}

	cResult, release := b.runStoreOp(ctx, op)
	defer release()

	status := b.completeOp(op.opID, &cResult)
	if status == C.COSMOS_STATUS_SUCCESS {
		return
	}
	httpStatus, _ := unpackStatus(status)
	if httpStatus == http.StatusNotFound {
		// The Rust caller was cancelled or the store closed before completion arrived.
		return
	}

	// If a custom Go store produced an invalid outcome (for example an empty concurrency token),
	// complete the op with a permanent LeaseStoreError so the awaiting Rust future fails cleanly
	// instead of remaining stranded.
	fallback, releaseFallback := buildNativeLeaseOpErrorResult(
		NewPermanentLeaseStoreError(fmt.Errorf("azcosmos: invalid lease store response for op %d (status %d)", op.opID, status)),
	)
	defer releaseFallback()
	_ = b.completeOp(op.opID, &fallback)
}

func (b *nativeLeaseStoreBridge) completeOp(opID uint64, result *C.cosmos_cfp_lease_op_result_t) C.cosmos_status_code_t {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.handle == nil {
		return C.cosmos_status_code_t(http.StatusNotFound << 16)
	}
	return C.cosmos_cfp_lease_store_complete_op(b.handle, C.uint64_t(opID), result) //nolint:gocritic // dupSubExpr targets cgo-generated code.
}

func (b *nativeLeaseStoreBridge) runStoreOp(ctx context.Context, op *nativeCFPLeaseOp) (res C.cosmos_cfp_lease_op_result_t, release func()) {
	defer func() {
		if r := recover(); r != nil {
			res, release = buildNativeLeaseOpErrorResult(
				NewPermanentLeaseStoreError(fmt.Errorf("azcosmos: custom lease store panicked: %v", r)),
			)
		}
	}()

	switch op.kind {
	case C.COSMOS_CFP_LEASE_OP_KIND_VALIDATE:
		if err := b.store.Validate(ctx); err != nil {
			return buildNativeLeaseOpErrorResult(err)
		}
		return C.cosmos_cfp_lease_op_result_default(), func() {}

	case C.COSMOS_CFP_LEASE_OP_KIND_READ:
		rec, err := b.store.Read(ctx, op.workloadKey, op.id)
		if err != nil {
			return buildNativeLeaseOpErrorResult(err)
		}
		if rec == nil {
			r := C.cosmos_cfp_lease_op_result_default()
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_NOT_FOUND
			return r, func() {}
		}
		return buildNativeLeaseOpRecordsResult([]LeaseStoreRecord{*rec}, "")

	case C.COSMOS_CFP_LEASE_OP_KIND_LIST:
		var limit uint32
		if op.limit > 0 {
			if op.limit > math.MaxUint32 {
				limit = math.MaxUint32
			} else {
				limit = uint32(op.limit)
			}
		}
		page, err := b.store.List(ctx, op.workloadKey, op.continuation, limit)
		if err != nil {
			return buildNativeLeaseOpErrorResult(err)
		}
		return buildNativeLeaseOpRecordsResult(page.Records, page.Continuation)

	case C.COSMOS_CFP_LEASE_OP_KIND_CREATE:
		outcome, err := b.store.Create(ctx, op.workloadKey, op.id, op.payload)
		if err != nil {
			return buildNativeLeaseOpErrorResult(err)
		}
		if !outcome.Applied {
			r := C.cosmos_cfp_lease_op_result_default()
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_ALREADY_EXISTS
			return r, func() {}
		}
		if outcome.ConcurrencyToken == "" {
			return buildNativeLeaseOpErrorResult(
				NewPermanentLeaseStoreError(errors.New("azcosmos: lease store Create returned empty concurrency token")),
			)
		}
		return buildNativeLeaseOpTokenResult(outcome.ConcurrencyToken)

	case C.COSMOS_CFP_LEASE_OP_KIND_REPLACE:
		outcome, err := b.store.Replace(ctx, op.workloadKey, op.id, op.expectedConcurrencyToken, op.payload)
		if err != nil {
			return buildNativeLeaseOpErrorResult(err)
		}
		switch outcome.Kind {
		case ConditionalOutcomeApplied:
			if outcome.Value == "" {
				return buildNativeLeaseOpErrorResult(
					NewPermanentLeaseStoreError(errors.New("azcosmos: lease store Replace returned empty concurrency token")),
				)
			}
			return buildNativeLeaseOpTokenResult(outcome.Value)
		case ConditionalOutcomeConcurrencyMismatch:
			r := C.cosmos_cfp_lease_op_result_default()
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_CONCURRENCY_MISMATCH
			return r, func() {}
		case ConditionalOutcomeNotFound:
			r := C.cosmos_cfp_lease_op_result_default()
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_NOT_FOUND
			return r, func() {}
		default:
			return buildNativeLeaseOpErrorResult(
				NewPermanentLeaseStoreError(fmt.Errorf("azcosmos: lease store Replace returned invalid outcome kind %d", outcome.Kind)),
			)
		}

	case C.COSMOS_CFP_LEASE_OP_KIND_DELETE:
		outcome, err := b.store.Delete(ctx, op.workloadKey, op.id, op.expectedConcurrencyToken)
		if err != nil {
			return buildNativeLeaseOpErrorResult(err)
		}
		r := C.cosmos_cfp_lease_op_result_default()
		switch outcome.Kind {
		case ConditionalOutcomeApplied:
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_OK
		case ConditionalOutcomeConcurrencyMismatch:
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_CONCURRENCY_MISMATCH
		case ConditionalOutcomeNotFound:
			r.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_NOT_FOUND
		default:
			return buildNativeLeaseOpErrorResult(
				NewPermanentLeaseStoreError(fmt.Errorf("azcosmos: lease store Delete returned invalid outcome kind %d", outcome.Kind)),
			)
		}
		return r, func() {}

	default:
		return buildNativeLeaseOpErrorResult(
			NewPermanentLeaseStoreError(fmt.Errorf("azcosmos: unsupported native lease op kind %d", op.kind)),
		)
	}
}

func (b *nativeLeaseStoreBridge) close() {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		handle := b.handle
		b.mu.Unlock()

		// Signal the native FfiLeaseStore to wake any blocked next_op with EOF and fail any
		// awaiting Rust lease calls, then wait for both the poller and all op goroutines before
		// freeing the native store handle.
		if handle != nil {
			C.cosmos_cfp_lease_store_close(handle)
		}
		b.pollCancel()
		b.opCancel()
		<-b.pollDone
		b.opsWG.Wait()

		b.mu.Lock()
		handle = b.handle
		b.handle = nil
		b.mu.Unlock()
		C.cosmos_cfp_lease_store_free(handle)
	})
}

func buildNativeLeaseOpTokenResult(token string) (C.cosmos_cfp_lease_op_result_t, func()) {
	res := C.cosmos_cfp_lease_op_result_default()
	res.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_OK
	cToken, alloc := toNativeString(token)
	res.concurrency_token = cToken
	return res, func() { C.free(alloc) }
}

func buildNativeLeaseOpRecordsResult(records []LeaseStoreRecord, continuation string) (C.cosmos_cfp_lease_op_result_t, func()) {
	res := C.cosmos_cfp_lease_op_result_default()
	res.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_OK

	var allocations []unsafe.Pointer
	release := func() {
		for i := len(allocations) - 1; i >= 0; i-- {
			C.free(allocations[i])
		}
	}

	if len(records) > 0 {
		// Allocate the record array and every nested string/byte buffer in C memory so cgo never
		// sees Go pointers embedded inside a C struct passed to cosmos_cfp_lease_store_complete_op.
		array := (*C.cosmos_cfp_lease_record_t)(C.calloc(
			C.size_t(len(records)),
			C.size_t(unsafe.Sizeof(C.cosmos_cfp_lease_record_t{})),
		))
		allocations = append(allocations, unsafe.Pointer(array))
		slice := unsafe.Slice(array, len(records))
		for i, rec := range records {
			cID, idAlloc := toNativeString(rec.ID)
			allocations = append(allocations, idAlloc)
			cTok, tokAlloc := toNativeString(rec.ConcurrencyToken)
			allocations = append(allocations, tokAlloc)
			slice[i] = C.cosmos_cfp_lease_record_t{
				id:                cID,
				concurrency_token: cTok,
			}
			if len(rec.Payload) > 0 {
				buf := C.CBytes(rec.Payload)
				allocations = append(allocations, buf)
				slice[i].payload = (*C.uint8_t)(buf)
				slice[i].payload_len = C.uintptr_t(len(rec.Payload))
			}
		}
		res.records = array
		res.records_len = C.uintptr_t(len(records))
	}

	if continuation != "" {
		cCont, contAlloc := toNativeString(continuation)
		allocations = append(allocations, contAlloc)
		res.continuation = cCont
	}

	return res, release
}

func buildNativeLeaseOpErrorResult(err error) (C.cosmos_cfp_lease_op_result_t, func()) {
	res := C.cosmos_cfp_lease_op_result_default()
	res.outcome = C.COSMOS_CFP_LEASE_OP_OUTCOME_ERROR
	isTransient, writeNotApplied, retryAfter, msg := classifyLeaseStoreError(err)
	if isTransient {
		res.error_is_transient = 1
	}
	if writeNotApplied {
		res.error_write_not_applied = 1
	}
	if retryAfter > 0 {
		res.error_retry_after_ms = C.int64_t(durationMilliseconds(retryAfter))
	}
	if msg == "" {
		return res, func() {}
	}
	cMsg, alloc := toNativeString(msg)
	res.error_message = cMsg
	return res, func() { C.free(alloc) }
}

type nativeLeaseOpResultSnapshot struct {
	outcome         int32
	token           string
	records         []LeaseStoreRecord
	continuation    string
	isTransient     uint8
	writeNotApplied uint8
	retryAfterMS    int64
	errorMessage    string
}

// inspectNativeLeaseOpTokenResult converts a token result and reads it back in Go types for tests.
func inspectNativeLeaseOpTokenResult(token string) nativeLeaseOpResultSnapshot {
	return inspectNativeLeaseOpResult(func() (C.cosmos_cfp_lease_op_result_t, func()) {
		return buildNativeLeaseOpTokenResult(token)
	})
}

// inspectNativeLeaseOpRecordsResult converts a records/list result and reads it back for tests.
func inspectNativeLeaseOpRecordsResult(records []LeaseStoreRecord, continuation string) nativeLeaseOpResultSnapshot {
	return inspectNativeLeaseOpResult(func() (C.cosmos_cfp_lease_op_result_t, func()) {
		return buildNativeLeaseOpRecordsResult(records, continuation)
	})
}

// inspectNativeLeaseOpErrorResult converts an error result and reads it back in Go types for tests.
func inspectNativeLeaseOpErrorResult(err error) nativeLeaseOpResultSnapshot {
	return inspectNativeLeaseOpResult(func() (C.cosmos_cfp_lease_op_result_t, func()) {
		return buildNativeLeaseOpErrorResult(err)
	})
}

// inspectNativeLeaseOpResult converts a store operation result and reads it back in Go types for
// native ABI mapping tests.
func inspectNativeLeaseOpResult(build func() (C.cosmos_cfp_lease_op_result_t, func())) nativeLeaseOpResultSnapshot {
	res, release := build()
	defer release()

	snap := nativeLeaseOpResultSnapshot{
		outcome:         int32(res.outcome),
		token:           fromNativeString(res.concurrency_token),
		continuation:    fromNativeString(res.continuation),
		isTransient:     uint8(res.error_is_transient),
		writeNotApplied: uint8(res.error_write_not_applied),
		retryAfterMS:    int64(res.error_retry_after_ms),
		errorMessage:    fromNativeString(res.error_message),
	}
	if res.records != nil && res.records_len > 0 {
		raw := unsafe.Slice(res.records, int(res.records_len))
		snap.records = make([]LeaseStoreRecord, len(raw))
		for i := range raw {
			var payload []byte
			if raw[i].payload != nil && raw[i].payload_len > 0 {
				payload = C.GoBytes(unsafe.Pointer(raw[i].payload), C.int(raw[i].payload_len))
			}
			snap.records[i] = LeaseStoreRecord{
				ID:               fromNativeString(raw[i].id),
				ConcurrencyToken: fromNativeString(raw[i].concurrency_token),
				Payload:          payload,
			}
		}
	}
	return snap
}
