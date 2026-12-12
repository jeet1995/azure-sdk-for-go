// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//go:build cgo && ((darwin && !ios && arm64) || (linux && !android && amd64))

package azcosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestEmulatorChangeFeedProcessorInMemoryLeaseStore exercises the full Tier B PoC end-to-end:
// Go ChangeFeedProcessor -> pull-based Rust DriverProcessorRuntime (cosmos_cfp_*) ->
// host-polled FfiLeaseStore (cosmos_cfp_lease_store_*) -> Go InMemoryLeaseStore.
func TestEmulatorChangeFeedProcessorInMemoryLeaseStore(t *testing.T) {
	container := emulatorContainer(t)
	leaseStore := NewInMemoryLeaseStore()

	prefix := fmt.Sprintf("cfp-inmem-%d", time.Now().UnixNano())
	initialIDs := map[string]bool{prefix + "-1": false, prefix + "-2": false}
	for id := range initialIDs {
		seedChangeFeedEmulatorItem(t, container, NewPartitionKeyString(id), id, id, "child")
	}

	var failedOnce atomic.Bool
	var mu sync.Mutex
	seen := map[string]int{}
	initialDone := make(chan struct{}, 1)
	afterRestartDone := make(chan struct{}, 1)
	restartID := prefix + "-3"

	handler := func(_ context.Context, _ string, items []json.RawMessage) error {
		matchedInitial := false
		for _, raw := range items {
			id := changeFeedEmulatorItemID(t, raw)
			if _, ok := initialIDs[id]; ok {
				matchedInitial = true
			}
		}
		if matchedInitial && failedOnce.CompareAndSwap(false, true) {
			return errors.New("intentional PoC handler error to trigger replay")
		}

		mu.Lock()
		for _, raw := range items {
			id := changeFeedEmulatorItemID(t, raw)
			if _, ok := initialIDs[id]; ok || id == restartID {
				seen[id]++
			}
		}
		allInitial := seen[prefix+"-1"] > 0 && seen[prefix+"-2"] > 0
		gotRestart := seen[restartID] > 0
		mu.Unlock()

		if allInitial {
			select {
			case initialDone <- struct{}{}:
			default:
			}
		}
		if gotRestart {
			select {
			case afterRestartDone <- struct{}{}:
			default:
			}
		}
		return nil
	}

	opts := (&ChangeFeedProcessorOptions{
		WorkloadName:            prefix,
		WorkerName:              "go-poc-worker-1",
		StartFrom:               NewChangeFeedStartFromBeginning(),
		CheckpointPolicy:        NewChangeFeedCheckpointPolicyEager(),
		FeedPollDelay:           200 * time.Millisecond,
		LeaseRenewInterval:      2 * time.Second,
		LeaseExpirationInterval: 6 * time.Second,
	}).WithCustomLeaseStore(leaseStore)

	proc1, err := container.NewChangeFeedProcessor(handler, opts)
	require.NoError(t, err)
	require.NoError(t, proc1.Start(t.Context()))

	select {
	case <-initialDone:
	case <-time.After(30 * time.Second):
		_ = proc1.Close()
		t.Fatal("timed out waiting for initial items through Go InMemoryLeaseStore")
	}

	require.True(t, failedOnce.Load(), "handler error replay path should have executed")
	require.NoError(t, proc1.Stop(t.Context()))
	require.NoError(t, proc1.Close())

	mu.Lock()
	initialCount1 := seen[prefix+"-1"]
	initialCount2 := seen[prefix+"-2"]
	mu.Unlock()
	require.Equal(t, 1, initialCount1)
	require.Equal(t, 1, initialCount2)

	// Ingest a third item and start a second processor reusing the same Go InMemoryLeaseStore.
	// Previously checkpointed items must not be replayed.
	seedChangeFeedEmulatorItem(t, container, NewPartitionKeyString(restartID), restartID, restartID, "child")

	opts2 := *opts
	opts2.WorkerName = "go-poc-worker-2"
	proc2, err := container.NewChangeFeedProcessor(handler, &opts2)
	require.NoError(t, err)
	require.NoError(t, proc2.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, proc2.Close()) })

	select {
	case <-afterRestartDone:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for post-restart item")
	}
	require.NoError(t, proc2.Stop(t.Context()))

	mu.Lock()
	require.Equal(t, 1, seen[prefix+"-1"], "checkpointed item 1 must not replay after restart")
	require.Equal(t, 1, seen[prefix+"-2"], "checkpointed item 2 must not replay after restart")
	require.Equal(t, 1, seen[restartID], "new item must be delivered after restart")
	mu.Unlock()
}

// TestEmulatorChangeFeedProcessorCosmosLeaseContainer exercises Tier A (built-in Rust
// CosmosDbLeaseStore) end-to-end when AZCOSMOS_LEASE_CONTAINER is configured.
func TestEmulatorChangeFeedProcessorCosmosLeaseContainer(t *testing.T) {
	leaseContainerID := os.Getenv("AZCOSMOS_LEASE_CONTAINER")
	if leaseContainerID == "" {
		t.Skip("set AZCOSMOS_LEASE_CONTAINER to run the Cosmos DB lease-container CFP test")
	}
	client, databaseID, containerID := emulatorClient(t)
	monitored, err := client.NewContainer(t.Context(), databaseID, containerID)
	require.NoError(t, err)
	leases, err := client.NewContainer(t.Context(), databaseID, leaseContainerID)
	require.NoError(t, err)

	prefix := fmt.Sprintf("cfp-cosmos-%d", time.Now().UnixNano())
	targetID := prefix + "-1"
	seedChangeFeedEmulatorItem(t, monitored, NewPartitionKeyString(targetID), targetID, targetID, "child")

	delivered := make(chan struct{}, 1)
	proc, err := monitored.NewChangeFeedProcessor(
		func(_ context.Context, _ string, items []json.RawMessage) error {
			for _, raw := range items {
				if changeFeedEmulatorItemID(t, raw) == targetID {
					select {
					case delivered <- struct{}{}:
					default:
					}
				}
			}
			return nil
		},
		&ChangeFeedProcessorOptions{
			WorkloadName:            prefix,
			WorkerName:              "go-poc-cosmos-worker",
			StartFrom:               NewChangeFeedStartFromBeginning(),
			CheckpointPolicy:        NewChangeFeedCheckpointPolicyEager(),
			LeaseContainer:          leases,
			FeedPollDelay:           200 * time.Millisecond,
			LeaseRenewInterval:      2 * time.Second,
			LeaseExpirationInterval: 6 * time.Second,
		},
	)
	require.NoError(t, err)
	require.NoError(t, proc.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, proc.Close()) })

	select {
	case <-delivered:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for item through CosmosDbLeaseStore")
	}
	require.NoError(t, proc.Stop(t.Context()))
}

// TestEmulatorChangeFeedProcessorMultiWorkerInMemoryLeaseStore runs two Go ChangeFeedProcessor
// instances sharing one WorkloadName and one Go InMemoryLeaseStore with explicit multi-worker
// balancing options (LeaseAcquireInterval, MaxScaleCount, MaxLeasesToAcquirePerCycle), verifying
// coordinated multi-worker lease sharing and zero missing changes.
func TestEmulatorChangeFeedProcessorMultiWorkerInMemoryLeaseStore(t *testing.T) {
	container := emulatorContainer(t)
	leaseStore := NewInMemoryLeaseStore()

	prefix := fmt.Sprintf("cfp-mw-inmem-%d", time.Now().UnixNano())
	const itemCount = 16
	expected := make(map[string]struct{}, itemCount)
	for i := range itemCount {
		id := fmt.Sprintf("%s-%02d", prefix, i)
		expected[id] = struct{}{}
		seedChangeFeedEmulatorItem(t, container, NewPartitionKeyString(id), id, id, "child")
	}

	var mu sync.Mutex
	seen := make(map[string]int, itemCount)
	workerLeases := map[string]map[string]struct{}{
		"go-mw-worker-1": {},
		"go-mw-worker-2": {},
	}
	allDone := make(chan struct{}, 1)

	makeHandler := func(workerName string) ChangeFeedHandler {
		return func(_ context.Context, leaseToken string, items []json.RawMessage) error {
			mu.Lock()
			workerLeases[workerName][leaseToken] = struct{}{}
			for _, raw := range items {
				id := changeFeedEmulatorItemID(t, raw)
				if _, ok := expected[id]; ok {
					seen[id]++
				}
			}
			complete := len(seen) == itemCount
			mu.Unlock()
			if complete {
				select {
				case allDone <- struct{}{}:
				default:
				}
			}
			return nil
		}
	}

	newWorker := func(workerName string) *ChangeFeedProcessor {
		opts := (&ChangeFeedProcessorOptions{
			WorkloadName:               prefix,
			WorkerName:                 workerName,
			StartFrom:                  NewChangeFeedStartFromBeginning(),
			CheckpointPolicy:           NewChangeFeedCheckpointPolicyEager(),
			FeedPollDelay:              200 * time.Millisecond,
			LeaseRenewInterval:         time.Second,
			LeaseExpirationInterval:    4 * time.Second,
			LeaseAcquireInterval:       time.Second,
			MaxScaleCount:              2,
			MaxLeasesToAcquirePerCycle: 2,
			MaxItemCount:               5,
		}).WithCustomLeaseStore(leaseStore)
		proc, err := container.NewChangeFeedProcessor(makeHandler(workerName), opts)
		require.NoError(t, err)
		return proc
	}

	worker1 := newWorker("go-mw-worker-1")
	worker2 := newWorker("go-mw-worker-2")
	require.NoError(t, worker1.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, worker1.Close()) })
	require.NoError(t, worker2.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, worker2.Close()) })

	select {
	case <-allDone:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for all items across multi-worker Go processors")
	}

	require.NoError(t, worker1.Stop(t.Context()))
	require.NoError(t, worker2.Stop(t.Context()))

	mu.Lock()
	for id := range expected {
		require.GreaterOrEqual(t, seen[id], 1, "item %q must be delivered across multi-worker group", id)
	}
	totalObservedLeases := len(workerLeases["go-mw-worker-1"]) + len(workerLeases["go-mw-worker-2"])
	mu.Unlock()
	require.GreaterOrEqual(t, totalObservedLeases, 1, "at least one lease must have been processed")

	// Verify the shared Go InMemoryLeaseStore holds coordination records for this workload and
	// that all leases were cleanly released on Stop.
	leaseStore.mu.Lock()
	var workloadKey string
	for k := range leaseStore.records {
		if strings.HasPrefix(k, prefix+"_") {
			workloadKey = k
			break
		}
	}
	leaseStore.mu.Unlock()
	require.NotEmpty(t, workloadKey, "shared InMemoryLeaseStore must contain records for workload %q", prefix)

	page, err := leaseStore.List(t.Context(), workloadKey, "", 0)
	require.NoError(t, err)
	leaseCount := 0
	for _, rec := range page.Records {
		if rec.ID == ".info" || rec.ID == ".lock" {
			continue
		}
		leaseCount++
		var doc struct {
			Owner *string `json:"owner"`
		}
		require.NoError(t, json.Unmarshal(rec.Payload, &doc))
		require.Nil(t, doc.Owner, "lease %q must be released after both workers stop", rec.ID)
	}
	require.GreaterOrEqual(t, leaseCount, 1, "expected at least one lease record in shared store")
}

// TestEmulatorChangeFeedProcessorMultiWorkerCosmosLeaseContainer runs two Go ChangeFeedProcessor
// instances sharing one WorkloadName over a Cosmos DB lease container when
// AZCOSMOS_LEASE_CONTAINER is configured.
func TestEmulatorChangeFeedProcessorMultiWorkerCosmosLeaseContainer(t *testing.T) {
	leaseContainerID := os.Getenv("AZCOSMOS_LEASE_CONTAINER")
	if leaseContainerID == "" {
		t.Skip("set AZCOSMOS_LEASE_CONTAINER to run the multi-worker Cosmos DB lease-container CFP test")
	}
	client, databaseID, containerID := emulatorClient(t)
	monitored, err := client.NewContainer(t.Context(), databaseID, containerID)
	require.NoError(t, err)
	leases, err := client.NewContainer(t.Context(), databaseID, leaseContainerID)
	require.NoError(t, err)

	prefix := fmt.Sprintf("cfp-mw-cosmos-%d", time.Now().UnixNano())
	const itemCount = 12
	expected := make(map[string]struct{}, itemCount)
	for i := range itemCount {
		id := fmt.Sprintf("%s-%02d", prefix, i)
		expected[id] = struct{}{}
		seedChangeFeedEmulatorItem(t, monitored, NewPartitionKeyString(id), id, id, "child")
	}

	var mu sync.Mutex
	seen := make(map[string]int, itemCount)
	allDone := make(chan struct{}, 1)

	handler := func(_ context.Context, _ string, items []json.RawMessage) error {
		mu.Lock()
		for _, raw := range items {
			id := changeFeedEmulatorItemID(t, raw)
			if _, ok := expected[id]; ok {
				seen[id]++
			}
		}
		complete := len(seen) == itemCount
		mu.Unlock()
		if complete {
			select {
			case allDone <- struct{}{}:
			default:
			}
		}
		return nil
	}

	newWorker := func(workerName string) *ChangeFeedProcessor {
		proc, err := monitored.NewChangeFeedProcessor(handler, &ChangeFeedProcessorOptions{
			WorkloadName:               prefix,
			WorkerName:                 workerName,
			StartFrom:                  NewChangeFeedStartFromBeginning(),
			CheckpointPolicy:           NewChangeFeedCheckpointPolicyEager(),
			LeaseContainer:             leases,
			FeedPollDelay:              200 * time.Millisecond,
			LeaseRenewInterval:         time.Second,
			LeaseExpirationInterval:    4 * time.Second,
			LeaseAcquireInterval:       time.Second,
			MaxScaleCount:              2,
			MaxLeasesToAcquirePerCycle: 2,
			MaxItemCount:               5,
		})
		require.NoError(t, err)
		return proc
	}

	worker1 := newWorker("go-mw-cosmos-1")
	worker2 := newWorker("go-mw-cosmos-2")
	require.NoError(t, worker1.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, worker1.Close()) })
	require.NoError(t, worker2.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, worker2.Close()) })

	select {
	case <-allDone:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for all items across multi-worker Cosmos DB processors")
	}

	require.NoError(t, worker1.Stop(t.Context()))
	require.NoError(t, worker2.Stop(t.Context()))

	mu.Lock()
	defer mu.Unlock()
	for id := range expected {
		require.GreaterOrEqual(t, seen[id], 1, "item %q must be delivered across multi-worker group", id)
	}
}
