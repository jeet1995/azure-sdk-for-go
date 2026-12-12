// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//go:build cgo && ((darwin && !ios && arm64) || (linux && !android && amd64))

package azcosmos

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeCFPConfigMapping(t *testing.T) {
	instant := time.Date(2026, 6, 15, 12, 30, 0, 0, time.UTC)

	// Defaults keep unset numeric sentinels at -1.
	defaultReq := &changeFeedProcessorRequest{
		workloadName: "orders",
		workerName:   "worker-1",
		feedMode:     ChangeFeedModeLatestVersion,
		startFrom:    NewChangeFeedStartFromNow(),
	}
	snap := inspectNativeCFPConfig(defaultReq)
	require.Equal(t, "orders", snap.workloadName)
	require.Equal(t, "worker-1", snap.workerName)
	require.Equal(t, int32(0), snap.feedMode)
	require.Equal(t, int32(0), snap.checkpointPolicy)
	require.Equal(t, int64(-1), snap.deferredIntervalMS)
	require.Equal(t, int32(2), snap.startFrom)
	require.Empty(t, snap.startTime)
	require.Equal(t, int64(-1), snap.feedPollDelayMS)
	require.Equal(t, int64(-1), snap.leaseRenewIntervalMS)
	require.Equal(t, int64(-1), snap.leaseExpirationIntervalM)
	require.Equal(t, int64(-1), snap.leaseAcquireIntervalMS)
	require.Equal(t, int32(-1), snap.minScaleCount)
	require.Equal(t, int32(-1), snap.maxScaleCount)
	require.Equal(t, int32(-1), snap.maxLeasesToAcquirePerCycle)
	require.Equal(t, int32(-1), snap.maxItemCount)
	require.Equal(t, int32(-1), snap.pollerCount)

	// Explicit overrides map cleanly across the ABI.
	customReq := &changeFeedProcessorRequest{
		workloadName:               "audit",
		workerName:                 "worker-2",
		feedMode:                   ChangeFeedModeAllVersionsAndDeletes,
		startFrom:                  NewChangeFeedStartFromPointInTime(instant),
		checkpointPolicy:           NewChangeFeedCheckpointPolicyEager(),
		feedPollDelay:              250 * time.Millisecond,
		leaseRenewInterval:         2 * time.Second,
		leaseExpirationInterval:    10 * time.Second,
		leaseAcquireInterval:       3 * time.Second,
		minScaleCount:              1,
		maxScaleCount:              4,
		maxLeasesToAcquirePerCycle: 2,
		maxItemCount:               50,
	}
	snap = inspectNativeCFPConfig(customReq)
	require.Equal(t, int32(1), snap.feedMode)
	require.Equal(t, int32(1), snap.checkpointPolicy)
	require.Equal(t, int64(-1), snap.deferredIntervalMS, "eager policy must keep deferred interval unset (-1)")
	require.Equal(t, int32(3), snap.startFrom)
	require.Equal(t, "2026-06-15T12:30:00Z", snap.startTime)
	require.Equal(t, int64(250), snap.feedPollDelayMS)
	require.Equal(t, int64(2000), snap.leaseRenewIntervalMS)
	require.Equal(t, int64(10000), snap.leaseExpirationIntervalM)
	require.Equal(t, int64(3000), snap.leaseAcquireIntervalMS)
	require.Equal(t, int32(1), snap.minScaleCount)
	require.Equal(t, int32(4), snap.maxScaleCount)
	require.Equal(t, int32(2), snap.maxLeasesToAcquirePerCycle)
	require.Equal(t, int32(50), snap.maxItemCount)
	require.Equal(t, int32(-1), snap.pollerCount, "poller_count stays at internal driver default (-1)")

	// Deferred explicit interval propagates in milliseconds.
	deferredReq := *defaultReq
	deferredReq.checkpointPolicy = NewChangeFeedCheckpointPolicyDeferred(15 * time.Second)
	snap = inspectNativeCFPConfig(&deferredReq)
	require.Equal(t, int32(0), snap.checkpointPolicy)
	require.Equal(t, int64(15000), snap.deferredIntervalMS)
}

func TestNativeLeaseOpResultEncoding(t *testing.T) {
	tokenSnap := inspectNativeLeaseOpTokenResult("tok-42")
	require.Equal(t, int32(0), tokenSnap.outcome)
	require.Equal(t, "tok-42", tokenSnap.token)
	require.Empty(t, tokenSnap.records)
	require.Empty(t, tokenSnap.continuation)
	require.Equal(t, int64(-1), tokenSnap.retryAfterMS)

	records := []LeaseStoreRecord{
		{ID: ".info", ConcurrencyToken: "1", Payload: []byte(`{"version":1}`)},
		{ID: "00-FF", ConcurrencyToken: "2", Payload: nil},
	}
	listSnap := inspectNativeLeaseOpRecordsResult(records, "00-FF")
	require.Equal(t, int32(0), listSnap.outcome)
	require.Equal(t, records, listSnap.records)
	require.Equal(t, "00-FF", listSnap.continuation)

	emptyListSnap := inspectNativeLeaseOpRecordsResult(nil, "")
	require.Equal(t, int32(0), emptyListSnap.outcome)
	require.Empty(t, emptyListSnap.records)
	require.Empty(t, emptyListSnap.continuation)

	transientErr := NewTransientLeaseStoreError(errors.New("throttled")).
		WithWriteNotApplied().
		WithRetryAfter(350 * time.Millisecond)
	errSnap := inspectNativeLeaseOpErrorResult(transientErr)
	require.Equal(t, int32(4), errSnap.outcome)
	require.Equal(t, uint8(1), errSnap.isTransient)
	require.Equal(t, uint8(1), errSnap.writeNotApplied)
	require.Equal(t, int64(350), errSnap.retryAfterMS)
	require.Equal(t, "throttled", errSnap.errorMessage)

	permanentErrSnap := inspectNativeLeaseOpErrorResult(errors.New("access denied"))
	require.Equal(t, int32(4), permanentErrSnap.outcome)
	require.Equal(t, uint8(0), permanentErrSnap.isTransient)
	require.Equal(t, uint8(0), permanentErrSnap.writeNotApplied)
	require.Equal(t, int64(-1), permanentErrSnap.retryAfterMS)
	require.Equal(t, "access denied", permanentErrSnap.errorMessage)
}
