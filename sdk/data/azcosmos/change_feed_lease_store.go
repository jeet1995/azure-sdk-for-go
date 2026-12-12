// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package azcosmos

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"
)

// LeaseStoreRecord is a single persisted coordination record returned by a [ChangeFeedLeaseStore].
type LeaseStoreRecord struct {
	// ID is the logical record identifier within its workload (for example ".info", ".lock",
	// or "<min>-<max>").
	ID string
	// ConcurrencyToken is the opaque optimistic concurrency token assigned by the backing store.
	ConcurrencyToken string
	// Payload is the opaque record payload bytes.
	Payload []byte
}

// LeaseStoreListPage is one page of coordination records returned by [ChangeFeedLeaseStore.List].
type LeaseStoreListPage struct {
	// Records contains the coordination records returned in this page.
	Records []LeaseStoreRecord
	// Continuation is the token for fetching the next page, or empty when listing is complete.
	Continuation string
}

// CreateOutcome reports the result of an atomic create-if-absent operation on
// [ChangeFeedLeaseStore.Create].
type CreateOutcome struct {
	// Applied reports whether the record did not exist and was created. When false, a record with
	// the same (workloadKey, id) already existed and storage was not mutated.
	Applied bool
	// ConcurrencyToken is the concurrency token assigned to the newly created record when Applied
	// is true.
	ConcurrencyToken string
}

// NewCreateOutcomeApplied returns a [CreateOutcome] indicating that the record was created with
// concurrencyToken.
func NewCreateOutcomeApplied(concurrencyToken string) CreateOutcome {
	return CreateOutcome{
		Applied:          true,
		ConcurrencyToken: concurrencyToken,
	}
}

// NewCreateOutcomeAlreadyExists returns a [CreateOutcome] indicating that a record already existed
// and storage was not mutated.
func NewCreateOutcomeAlreadyExists() CreateOutcome {
	return CreateOutcome{Applied: false}
}

// ConditionalOutcomeKind classifies the result of an ETag-conditional mutation on
// [ChangeFeedLeaseStore.Replace] or [ChangeFeedLeaseStore.Delete].
type ConditionalOutcomeKind uint8

const (
	// ConditionalOutcomeApplied indicates the concurrency token matched and the mutation committed.
	ConditionalOutcomeApplied ConditionalOutcomeKind = iota + 1
	// ConditionalOutcomeConcurrencyMismatch indicates the record exists with a different
	// concurrency token and storage was not mutated.
	ConditionalOutcomeConcurrencyMismatch
	// ConditionalOutcomeNotFound indicates the record does not exist and storage was not mutated.
	ConditionalOutcomeNotFound
)

// ConditionalOutcome reports the result of an ETag-conditional mutation on
// [ChangeFeedLeaseStore.Replace] or [ChangeFeedLeaseStore.Delete].
type ConditionalOutcome[T any] struct {
	// Kind classifies whether the mutation applied, conflicted on concurrency token, or found no
	// record.
	Kind ConditionalOutcomeKind
	// Value holds the mutation result when Kind is [ConditionalOutcomeApplied] (for example, the
	// new concurrency token for Replace).
	Value T
}

// NewConditionalOutcomeApplied returns a [ConditionalOutcome] indicating the mutation committed
// with value.
func NewConditionalOutcomeApplied[T any](value T) ConditionalOutcome[T] {
	return ConditionalOutcome[T]{
		Kind:  ConditionalOutcomeApplied,
		Value: value,
	}
}

// NewConditionalOutcomeConcurrencyMismatch returns a [ConditionalOutcome] indicating the record
// existed with a different concurrency token and storage was not mutated.
func NewConditionalOutcomeConcurrencyMismatch[T any]() ConditionalOutcome[T] {
	return ConditionalOutcome[T]{Kind: ConditionalOutcomeConcurrencyMismatch}
}

// NewConditionalOutcomeNotFound returns a [ConditionalOutcome] indicating the record did not exist
// and storage was not mutated.
func NewConditionalOutcomeNotFound[T any]() ConditionalOutcome[T] {
	return ConditionalOutcome[T]{Kind: ConditionalOutcomeNotFound}
}

// LeaseStoreError classifies a failure returned by a [ChangeFeedLeaseStore].
//
// Errors are fail-safe by default: failed mutations are treated as having an unknown write outcome
// unless WriteNotApplied is explicitly set via [LeaseStoreError.WithWriteNotApplied].
type LeaseStoreError struct {
	// Transient reports whether the failure is temporary and eligible for retry.
	Transient bool
	// WriteNotApplied reports whether the backing store proved that this call did not mutate
	// storage. Leave false unless the store guarantees no write occurred.
	WriteNotApplied bool
	// RetryAfter is an optional delay hint supplied by the backing store before retrying.
	RetryAfter time.Duration
	// Message describes the failure when Cause is nil or additional context is helpful.
	Message string
	// Cause is the underlying error, if any.
	Cause error
}

// NewTransientLeaseStoreError creates a retryable [LeaseStoreError] with an unknown write outcome.
func NewTransientLeaseStoreError(cause error) *LeaseStoreError {
	return &LeaseStoreError{
		Transient: true,
		Cause:     cause,
	}
}

// NewPermanentLeaseStoreError creates a non-retryable [LeaseStoreError] with an unknown write
// outcome.
func NewPermanentLeaseStoreError(cause error) *LeaseStoreError {
	return &LeaseStoreError{
		Transient: false,
		Cause:     cause,
	}
}

// WithWriteNotApplied marks the error as proven not to have mutated storage and returns e.
func (e *LeaseStoreError) WithWriteNotApplied() *LeaseStoreError {
	e.WriteNotApplied = true
	return e
}

// WithRetryAfter attaches a retry delay hint to the error and returns e.
func (e *LeaseStoreError) WithRetryAfter(retryAfter time.Duration) *LeaseStoreError {
	e.RetryAfter = retryAfter
	return e
}

// Error implements the error interface.
func (e *LeaseStoreError) Error() string {
	switch {
	case e == nil:
		return "<nil>"
	case e.Message != "" && e.Cause != nil:
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	case e.Message != "":
		return e.Message
	case e.Cause != nil:
		return e.Cause.Error()
	case e.Transient:
		return "transient lease store error"
	default:
		return "permanent lease store error"
	}
}

// Unwrap returns the underlying cause for errors.Is and errors.As.
func (e *LeaseStoreError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// classifyLeaseStoreError extracts the fail-safe FFI error metadata from any Go error returned by
// a [ChangeFeedLeaseStore] method.
func classifyLeaseStoreError(err error) (isTransient bool, writeNotApplied bool, retryAfter time.Duration, message string) {
	if err == nil {
		return false, false, 0, ""
	}
	var leaseErr *LeaseStoreError
	if errors.As(err, &leaseErr) {
		retryAfter = leaseErr.RetryAfter
		if retryAfter < 0 {
			retryAfter = 0
		}
		return leaseErr.Transient, leaseErr.WriteNotApplied, retryAfter, leaseErr.Error()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Cancellation leaves mutation outcome unknown unless the store explicitly returns a
		// LeaseStoreError marked WithWriteNotApplied.
		return true, false, 0, err.Error()
	}
	return false, false, 0, err.Error()
}

// ChangeFeedLeaseStore is a pluggable, schema-blind lease storage backend for
// [ChangeFeedProcessor].
//
// Implementations must be safe for concurrent use, enforce atomic optimistic concurrency control
// using non-reused concurrency tokens for each (workloadKey, id) record, and distinguish confirmed
// absence ([ConditionalOutcomeNotFound]) from token mismatch
// ([ConditionalOutcomeConcurrencyMismatch]).
type ChangeFeedLeaseStore interface {
	// Validate runs an optional safety precheck invoked during bootstrap and monitoring.
	Validate(ctx context.Context) error
	// Read reads one coordination record, returning (nil, nil) only on confirmed absence.
	Read(ctx context.Context, workloadKey, id string) (*LeaseStoreRecord, error)
	// List lists coordination records for workloadKey, returning at most limit records per page
	// when limit > 0.
	List(ctx context.Context, workloadKey, continuation string, limit uint32) (LeaseStoreListPage, error)
	// Create atomically creates a record only if no record exists for (workloadKey, id).
	Create(ctx context.Context, workloadKey, id string, payload []byte) (CreateOutcome, error)
	// Replace atomically replaces a record only if its concurrency token matches
	// expectedConcurrencyToken.
	Replace(ctx context.Context, workloadKey, id, expectedConcurrencyToken string, payload []byte) (ConditionalOutcome[string], error)
	// Delete atomically deletes a record only if its concurrency token matches
	// expectedConcurrencyToken.
	Delete(ctx context.Context, workloadKey, id, expectedConcurrencyToken string) (ConditionalOutcome[struct{}], error)
}

type inMemoryRecord struct {
	concurrencyToken string
	payload          []byte
}

// InMemoryLeaseStore is an in-process [ChangeFeedLeaseStore] backed by a mutex-protected map.
//
// Every successful create or replace advances a strictly monotonic version counter so concurrency
// tokens are never reused across updates, identical-payload replacements, or delete-and-recreate
// cycles (ABA-safe). It is intended for single-process prototyping and testing; state is lost when
// the process exits.
type InMemoryLeaseStore struct {
	mu          sync.Mutex
	nextVersion uint64
	records     map[string]map[string]inMemoryRecord
}

// NewInMemoryLeaseStore constructs an empty [InMemoryLeaseStore].
func NewInMemoryLeaseStore() *InMemoryLeaseStore {
	return &InMemoryLeaseStore{
		records: make(map[string]map[string]inMemoryRecord),
	}
}

func (s *InMemoryLeaseStore) nextTokenLocked() string {
	s.nextVersion++
	return strconv.FormatUint(s.nextVersion, 10)
}

func checkLeaseStoreContext(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return NewTransientLeaseStoreError(err).WithWriteNotApplied()
	}
	return nil
}

// Validate checks context cancellation and succeeds for the in-memory store.
func (s *InMemoryLeaseStore) Validate(ctx context.Context) error {
	return checkLeaseStoreContext(ctx)
}

// Read returns a defensive copy of the record for (workloadKey, id), or (nil, nil) if absent.
func (s *InMemoryLeaseStore) Read(ctx context.Context, workloadKey, id string) (*LeaseStoreRecord, error) {
	if err := checkLeaseStoreContext(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	workload := s.records[workloadKey]
	if workload == nil {
		return nil, nil
	}
	rec, ok := workload[id]
	if !ok {
		return nil, nil
	}
	return &LeaseStoreRecord{
		ID:               id,
		ConcurrencyToken: rec.concurrencyToken,
		Payload:          bytes.Clone(rec.payload),
	}, nil
}

// List returns coordination records for workloadKey in ascending ID order.
// When limit > 0, at most limit records are returned and Continuation holds the last returned ID
// whenever additional records follow.
func (s *InMemoryLeaseStore) List(ctx context.Context, workloadKey, continuation string, limit uint32) (LeaseStoreListPage, error) {
	if err := checkLeaseStoreContext(ctx); err != nil {
		return LeaseStoreListPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	workload := s.records[workloadKey]
	if len(workload) == 0 {
		return LeaseStoreListPage{}, nil
	}

	keys := make([]string, 0, len(workload))
	for id := range workload {
		keys = append(keys, id)
	}
	slices.Sort(keys)

	start := 0
	if continuation != "" {
		start = sort.SearchStrings(keys, continuation)
		if start < len(keys) && keys[start] == continuation {
			start++
		}
	}
	if start >= len(keys) {
		return LeaseStoreListPage{}, nil
	}

	end := len(keys)
	nextContinuation := ""
	if limit > 0 && int(limit) < end-start {
		end = start + int(limit)
		nextContinuation = keys[end-1]
	}

	records := make([]LeaseStoreRecord, 0, end-start)
	for _, id := range keys[start:end] {
		rec := workload[id]
		records = append(records, LeaseStoreRecord{
			ID:               id,
			ConcurrencyToken: rec.concurrencyToken,
			Payload:          bytes.Clone(rec.payload),
		})
	}
	return LeaseStoreListPage{
		Records:      records,
		Continuation: nextContinuation,
	}, nil
}

// Create atomically inserts a record if no record exists for (workloadKey, id).
func (s *InMemoryLeaseStore) Create(ctx context.Context, workloadKey, id string, payload []byte) (CreateOutcome, error) {
	if err := checkLeaseStoreContext(ctx); err != nil {
		return CreateOutcome{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.records == nil {
		s.records = make(map[string]map[string]inMemoryRecord)
	}
	workload := s.records[workloadKey]
	if workload == nil {
		workload = make(map[string]inMemoryRecord)
		s.records[workloadKey] = workload
	}
	if _, exists := workload[id]; exists {
		return NewCreateOutcomeAlreadyExists(), nil
	}
	token := s.nextTokenLocked()
	workload[id] = inMemoryRecord{
		concurrencyToken: token,
		payload:          bytes.Clone(payload),
	}
	return NewCreateOutcomeApplied(token), nil
}

// Replace atomically updates (workloadKey, id) if its concurrency token matches
// expectedConcurrencyToken, always assigning a strictly new token even when payload is unchanged.
func (s *InMemoryLeaseStore) Replace(ctx context.Context, workloadKey, id, expectedConcurrencyToken string, payload []byte) (ConditionalOutcome[string], error) {
	if err := checkLeaseStoreContext(ctx); err != nil {
		return ConditionalOutcome[string]{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	workload := s.records[workloadKey]
	if workload == nil {
		return NewConditionalOutcomeNotFound[string](), nil
	}
	rec, exists := workload[id]
	if !exists {
		return NewConditionalOutcomeNotFound[string](), nil
	}
	if rec.concurrencyToken != expectedConcurrencyToken {
		return NewConditionalOutcomeConcurrencyMismatch[string](), nil
	}
	token := s.nextTokenLocked()
	workload[id] = inMemoryRecord{
		concurrencyToken: token,
		payload:          bytes.Clone(payload),
	}
	return NewConditionalOutcomeApplied(token), nil
}

// Delete atomically removes (workloadKey, id) if its concurrency token matches
// expectedConcurrencyToken.
func (s *InMemoryLeaseStore) Delete(ctx context.Context, workloadKey, id, expectedConcurrencyToken string) (ConditionalOutcome[struct{}], error) {
	if err := checkLeaseStoreContext(ctx); err != nil {
		return ConditionalOutcome[struct{}]{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	workload := s.records[workloadKey]
	if workload == nil {
		return NewConditionalOutcomeNotFound[struct{}](), nil
	}
	rec, exists := workload[id]
	if !exists {
		return NewConditionalOutcomeNotFound[struct{}](), nil
	}
	if rec.concurrencyToken != expectedConcurrencyToken {
		return NewConditionalOutcomeConcurrencyMismatch[struct{}](), nil
	}
	delete(workload, id)
	if len(workload) == 0 {
		delete(s.records, workloadKey)
	}
	return NewConditionalOutcomeApplied(struct{}{}), nil
}
