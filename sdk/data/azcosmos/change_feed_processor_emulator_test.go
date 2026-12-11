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
		MaxConcurrentHandlers:   2,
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
