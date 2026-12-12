// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package azcosmos

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestInMemoryLeaseStoreCRUDAndABASafety(t *testing.T) {
	store := NewInMemoryLeaseStore()
	ctx := t.Context()

	require.NoError(t, store.Validate(ctx))

	// Absent read returns (nil, nil).
	rec, err := store.Read(ctx, "wl-1", "00-FF")
	require.NoError(t, err)
	require.Nil(t, rec)

	// Create applies once and copies payload defensively.
	payload := []byte(`{"id":"00-FF","continuation":"c1"}`)
	created, err := store.Create(ctx, "wl-1", "00-FF", payload)
	require.NoError(t, err)
	require.True(t, created.Applied)
	require.NotEmpty(t, created.ConcurrencyToken)
	payload[0] = 'X'

	// Duplicate create returns AlreadyExists without mutating stored data.
	dup, err := store.Create(ctx, "wl-1", "00-FF", []byte(`{"other":true}`))
	require.NoError(t, err)
	require.False(t, dup.Applied)
	require.Empty(t, dup.ConcurrencyToken)

	// Read returns defensive copy and keeps workloads isolated.
	rec, err = store.Read(ctx, "wl-1", "00-FF")
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.Equal(t, "00-FF", rec.ID)
	require.Equal(t, created.ConcurrencyToken, rec.ConcurrencyToken)
	require.Equal(t, []byte(`{"id":"00-FF","continuation":"c1"}`), rec.Payload)
	rec.Payload[0] = 'Y'

	recAgain, err := store.Read(ctx, "wl-1", "00-FF")
	require.NoError(t, err)
	require.Equal(t, []byte(`{"id":"00-FF","continuation":"c1"}`), recAgain.Payload)

	otherWorkload, err := store.Read(ctx, "wl-2", "00-FF")
	require.NoError(t, err)
	require.Nil(t, otherWorkload)

	// Identical-payload replace must still advance concurrency token (ABA-safe).
	tok1 := created.ConcurrencyToken
	repSame, err := store.Replace(ctx, "wl-1", "00-FF", tok1, []byte(`{"id":"00-FF","continuation":"c1"}`))
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeApplied, repSame.Kind)
	require.NotEmpty(t, repSame.Value)
	require.NotEqual(t, tok1, repSame.Value)

	// Stale token fails with ConcurrencyMismatch.
	staleRep, err := store.Replace(ctx, "wl-1", "00-FF", tok1, []byte(`{"stale":true}`))
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeConcurrencyMismatch, staleRep.Kind)

	// Replace on missing record returns NotFound.
	missingRep, err := store.Replace(ctx, "wl-1", "missing", tok1, []byte(`{}`))
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeNotFound, missingRep.Kind)

	// Delete with stale token returns ConcurrencyMismatch; current token deletes.
	staleDel, err := store.Delete(ctx, "wl-1", "00-FF", tok1)
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeConcurrencyMismatch, staleDel.Kind)

	tok2 := repSame.Value
	delOK, err := store.Delete(ctx, "wl-1", "00-FF", tok2)
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeApplied, delOK.Kind)

	delMissing, err := store.Delete(ctx, "wl-1", "00-FF", tok2)
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeNotFound, delMissing.Kind)

	// Delete + recreate must issue a strictly new token so old tokens never match (ABA-safe).
	recreated, err := store.Create(ctx, "wl-1", "00-FF", []byte(`{"recreated":true}`))
	require.NoError(t, err)
	require.True(t, recreated.Applied)
	require.NotEqual(t, tok1, recreated.ConcurrencyToken)
	require.NotEqual(t, tok2, recreated.ConcurrencyToken)

	abaAttempt, err := store.Replace(ctx, "wl-1", "00-FF", tok1, []byte(`{"aba":true}`))
	require.NoError(t, err)
	require.Equal(t, ConditionalOutcomeConcurrencyMismatch, abaAttempt.Kind)
}

func TestInMemoryLeaseStoreListPagination(t *testing.T) {
	store := NewInMemoryLeaseStore()
	ctx := t.Context()

	for _, id := range []string{"lease-c", "lease-a", "lease-d", "lease-b", ".info"} {
		res, err := store.Create(ctx, "wl", id, []byte(id))
		require.NoError(t, err)
		require.True(t, res.Applied)
	}
	res, err := store.Create(ctx, "other-wl", "lease-x", []byte("x"))
	require.NoError(t, err)
	require.True(t, res.Applied)

	var collected []string
	continuation := ""
	pages := 0
	for {
		page, err := store.List(ctx, "wl", continuation, 2)
		require.NoError(t, err)
		pages++
		for _, rec := range page.Records {
			collected = append(collected, rec.ID)
		}
		if page.Continuation == "" {
			break
		}
		continuation = page.Continuation
	}

	require.Equal(t, 3, pages)
	require.Equal(t, []string{".info", "lease-a", "lease-b", "lease-c", "lease-d"}, collected)

	// Limit 0 returns all records in one page.
	allPage, err := store.List(ctx, "wl", "", 0)
	require.NoError(t, err)
	require.Len(t, allPage.Records, 5)
	require.Empty(t, allPage.Continuation)

	// Unknown workload returns an empty page.
	emptyPage, err := store.List(ctx, "missing", "", 10)
	require.NoError(t, err)
	require.Empty(t, emptyPage.Records)
	require.Empty(t, emptyPage.Continuation)
}

func TestInMemoryLeaseStoreContextCancellationAndConcurrency(t *testing.T) {
	store := NewInMemoryLeaseStore()
	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.Create(cancelledCtx, "wl", "id", []byte(`{}`))
	var leaseErr *LeaseStoreError
	require.ErrorAs(t, err, &leaseErr)
	require.True(t, leaseErr.Transient)
	require.True(t, leaseErr.WriteNotApplied)
	require.ErrorIs(t, err, context.Canceled)

	rec, err := store.Read(t.Context(), "wl", "id")
	require.NoError(t, err)
	require.Nil(t, rec)

	// Concurrent create race: exactly one goroutine wins.
	const contenders = 16
	var wg sync.WaitGroup
	wins := make(chan string, contenders)
	wg.Add(contenders)
	for i := range contenders {
		go func(worker int) {
			defer wg.Done()
			outcome, createErr := store.Create(t.Context(), "race-wl", "shared-lease", []byte(fmt.Sprintf(`{"w":%d}`, worker)))
			require.NoError(t, createErr)
			if outcome.Applied {
				wins <- outcome.ConcurrencyToken
			}
		}(i)
	}
	wg.Wait()
	close(wins)
	require.Len(t, wins, 1)
}

func TestLeaseStoreErrorClassification(t *testing.T) {
	rootCause := errors.New("throttled")
	err := NewTransientLeaseStoreError(rootCause).
		WithWriteNotApplied().
		WithRetryAfter(250 * time.Millisecond)
	require.ErrorIs(t, err, rootCause)

	transient, writeNotApplied, retryAfter, msg := classifyLeaseStoreError(err)
	require.True(t, transient)
	require.True(t, writeNotApplied)
	require.Equal(t, 250*time.Millisecond, retryAfter)
	require.Equal(t, "throttled", msg)

	// Default fail-safe classification on plain cancellation and unknown errors.
	transient, writeNotApplied, retryAfter, _ = classifyLeaseStoreError(context.DeadlineExceeded)
	require.True(t, transient)
	require.False(t, writeNotApplied)
	require.Zero(t, retryAfter)

	transient, writeNotApplied, retryAfter, _ = classifyLeaseStoreError(errors.New("boom"))
	require.False(t, transient)
	require.False(t, writeNotApplied)
	require.Zero(t, retryAfter)
}
