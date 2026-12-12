// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//go:build cgo && ((darwin && !ios && arm64) || (linux && !android && amd64))

package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	azcosmos "github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos/v2"
	"github.com/stretchr/testify/require"
)

// TestAzureLiveChangeFeedProcessor exercises GoV2 multi-worker Change Feed Processor against a
// live Azure Cosmos DB account. It is deliberately separate from TestAzureLive and the pinned
// 6-scenario catalog.
func TestAzureLiveChangeFeedProcessor(t *testing.T) {
	if os.Getenv("AZURE_COSMOS_E2E_BACKEND") != "azureLive" {
		t.Skip("set AZURE_COSMOS_E2E_BACKEND=azureLive for opt-in live CFP tests")
	}
	require.Empty(t, os.Getenv("EMULATOR"), "live and emulator selection must not be combined")
	require.Equal(t, "live", os.Getenv("AZURE_RECORD_MODE"), "live tests must never use playback credentials")

	endpoint := os.Getenv("AZCOSMOS_ENDPOINT")
	databaseID := os.Getenv("AZCOSMOS_DATABASE")
	containerID := os.Getenv("AZCOSMOS_CONTAINER")
	leaseContainerID := os.Getenv("AZCOSMOS_LEASE_CONTAINER")

	target, err := url.Parse(endpoint)
	liveNoError(t, "parse live account endpoint", err)
	require.True(t, target.Scheme == "https" && target.Hostname() != "" &&
		target.User == nil && target.RawQuery == "" && target.Fragment == "",
		"an explicit HTTPS account endpoint without credentials or query is required")
	require.NotEmpty(t, databaseID, "AZCOSMOS_DATABASE is required")
	require.NotEmpty(t, containerID, "AZCOSMOS_CONTAINER is required")

	authMode := "entra"
	if os.Getenv("AZCOSMOS_KEY") != "" {
		authMode = "key"
	}
	t.Logf("backend=azureLive suite=cfp auth=%s target=%s/%s go=%s",
		authMode, runtime.GOOS, runtime.GOARCH, runtime.Version())

	t.Run("multi-worker-in-memory-lease-store", func(t *testing.T) {
		runLiveCFPMultiWorkerInMemoryLeaseStore(t, endpoint, databaseID, containerID)
	})

	t.Run("multi-worker-cosmos-lease-container", func(t *testing.T) {
		if leaseContainerID == "" {
			t.Skip("set AZCOSMOS_LEASE_CONTAINER to run the Cosmos DB lease-container live CFP test")
		}
		runLiveCFPMultiWorkerCosmosLeaseContainer(t, endpoint, databaseID, containerID, leaseContainerID)
	})
}

func runLiveCFPMultiWorkerInMemoryLeaseStore(t *testing.T, endpoint, databaseID, containerID string) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)

	writerClient := newLiveCFPClient(t, ctx, endpoint)
	worker1Client := newLiveCFPClient(t, ctx, endpoint)
	worker2Client := newLiveCFPClient(t, ctx, endpoint)

	writerContainer, pkField := openLiveCFPMonitoredContainer(t, ctx, writerClient, databaseID, containerID)
	worker1Container, err := worker1Client.NewContainer(ctx, databaseID, containerID)
	liveNoError(t, "open worker-1 monitored container", err)
	worker2Container, err := worker2Client.NewContainer(ctx, databaseID, containerID)
	liveNoError(t, "open worker-2 monitored container", err)

	runID := liveCFPRandomHex(t, 8)
	workloadName := "gov2-live-cfp-" + runID
	docPrefix := "go-live-cfp-" + runID + "-inmem-"

	cleanupTracker := newLiveCFPDocCleanup(t, writerContainer)
	store := newObservingInMemoryLeaseStore(workloadName + "_")
	tracker := newLiveCFPTracker(docPrefix)

	newWorker := func(workerName string, container *azcosmos.ContainerClient) *azcosmos.ChangeFeedProcessor {
		opts := (&azcosmos.ChangeFeedProcessorOptions{
			WorkloadName:            workloadName,
			WorkerName:              workerName,
			StartFrom:               azcosmos.NewChangeFeedStartFromNow(),
			CheckpointPolicy:        azcosmos.NewChangeFeedCheckpointPolicyEager(),
			FeedPollDelay:           100 * time.Millisecond,
			LeaseRenewInterval:      3 * time.Second,
			LeaseExpirationInterval: 15 * time.Second,
			LeaseAcquireInterval:    2 * time.Second,
			MaxItemCount:            25,
			ErrorHandler: func(err error) {
				t.Logf("worker=%s background error: %s", workerName, liveErrorSummary(err))
			},
		}).WithCustomLeaseStore(store)
		proc, err := container.NewChangeFeedProcessor(tracker.handler(workerName), opts)
		liveNoError(t, "construct "+workerName, err)
		t.Cleanup(func() { liveNoError(t, "close "+workerName, proc.Close()) })
		return proc
	}

	worker1 := newWorker("worker-1", worker1Container)
	worker2 := newWorker("worker-2", worker2Container)

	liveNoError(t, "start worker-1", worker1.Start(ctx))
	liveNoError(t, "start worker-2", worker2.Start(ctx))

	leaseCount := waitForLiveCFPBaseline(t, ctx, 45*time.Second, store.snapshot)
	t.Logf("in-memory baseline ready: leases=%d", leaseCount)

	itemCount := min(max(24, leaseCount*6), 60)
	docs := make([]liveCFPSeededDoc, 0, itemCount)
	wantCreates := make(map[string]int, itemCount)
	for i := range itemCount {
		id := fmt.Sprintf("%s%03d", docPrefix, i)
		doc := seedLiveCFPDocument(t, ctx, writerContainer, pkField, id, 1, "wave1", cleanupTracker)
		docs = append(docs, doc)
		wantCreates[id] = 1
	}

	tracker.waitForVersions(t, ctx, 60*time.Second, wantCreates, "")

	// Replace a spread of documents after creates land so LatestVersion does not coalesce create+replace.
	wantUpdates := make(map[string]int)
	for i := 0; i < len(docs); i += 3 {
		doc := docs[i]
		replaceLiveCFPDocument(t, ctx, writerContainer, pkField, doc, 2, "wave1-update")
		wantUpdates[doc.id] = 2
	}

	tracker.waitForVersions(t, ctx, 60*time.Second, wantUpdates, "")

	w1Count, w2Count := tracker.workerDeliveryCount("worker-1"), tracker.workerDeliveryCount("worker-2")
	t.Logf("in-memory deliveries: leases=%d worker-1=%d worker-2=%d", leaseCount, w1Count, w2Count)
	if leaseCount >= 2 {
		require.Positive(t, w1Count, "worker-1 must participate when container has >= 2 physical partitions")
		require.Positive(t, w2Count, "worker-2 must participate when container has >= 2 physical partitions")
	} else {
		require.Positive(t, w1Count+w2Count, "at least one worker must deliver changes")
	}

	liveNoError(t, "stop worker-1", worker1.Stop(ctx))
	liveNoError(t, "stop worker-2", worker2.Stop(ctx))
	liveNoError(t, "close worker-1", worker1.Close())
	liveNoError(t, "close worker-2", worker2.Close())

	leases, err := store.snapshot(ctx)
	liveNoError(t, "read final in-memory leases", err)
	require.Len(t, leases, leaseCount)
	for _, lease := range leases {
		require.Empty(t, lease.owner, "lease %q must be released after both workers stop", lease.id)
	}
}

func runLiveCFPMultiWorkerCosmosLeaseContainer(t *testing.T, endpoint, databaseID, containerID, leaseContainerID string) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)

	writerClient := newLiveCFPClient(t, ctx, endpoint)
	worker1Client := newLiveCFPClient(t, ctx, endpoint)
	worker2Client := newLiveCFPClient(t, ctx, endpoint)

	writerContainer, pkField := openLiveCFPMonitoredContainer(t, ctx, writerClient, databaseID, containerID)
	writerLeaseContainer := openLiveCFPLeaseContainer(t, ctx, writerClient, databaseID, leaseContainerID)

	worker1Container, err := worker1Client.NewContainer(ctx, databaseID, containerID)
	liveNoError(t, "open worker-1 monitored container", err)
	worker1LeaseContainer, err := worker1Client.NewContainer(ctx, databaseID, leaseContainerID)
	liveNoError(t, "open worker-1 lease container", err)

	worker2Container, err := worker2Client.NewContainer(ctx, databaseID, containerID)
	liveNoError(t, "open worker-2 monitored container", err)
	worker2LeaseContainer, err := worker2Client.NewContainer(ctx, databaseID, leaseContainerID)
	liveNoError(t, "open worker-2 lease container", err)

	runID := liveCFPRandomHex(t, 8)
	workloadName := "gov2-live-cfp-" + runID
	docPrefix := "go-live-cfp-" + runID + "-cosmos-"

	cleanupTracker := newLiveCFPDocCleanup(t, writerContainer)
	// Register lease-document cleanup before workers so LIFO cleanup stops workers first.
	t.Cleanup(func() {
		cleanupCosmosLeaseDocs(t, writerLeaseContainer, workloadName)
	})

	tracker := newLiveCFPTracker(docPrefix)

	newWorker := func(workerName string, monitored, leases *azcosmos.ContainerClient) *azcosmos.ChangeFeedProcessor {
		proc, err := monitored.NewChangeFeedProcessor(tracker.handler(workerName), &azcosmos.ChangeFeedProcessorOptions{
			WorkloadName:            workloadName,
			WorkerName:              workerName,
			StartFrom:               azcosmos.NewChangeFeedStartFromNow(),
			CheckpointPolicy:        azcosmos.NewChangeFeedCheckpointPolicyEager(),
			LeaseContainer:          leases,
			FeedPollDelay:           100 * time.Millisecond,
			LeaseRenewInterval:      3 * time.Second,
			LeaseExpirationInterval: 15 * time.Second,
			LeaseAcquireInterval:    2 * time.Second,
			MaxItemCount:            25,
			ErrorHandler: func(err error) {
				t.Logf("worker=%s background error: %s", workerName, liveErrorSummary(err))
			},
		})
		liveNoError(t, "construct "+workerName, err)
		t.Cleanup(func() { liveNoError(t, "close "+workerName, proc.Close()) })
		return proc
	}

	worker1 := newWorker("worker-1", worker1Container, worker1LeaseContainer)
	worker2 := newWorker("worker-2", worker2Container, worker2LeaseContainer)

	liveNoError(t, "start worker-1", worker1.Start(ctx))
	liveNoError(t, "start worker-2", worker2.Start(ctx))

	fetchCosmosLeases := func(pollCtx context.Context) ([]liveLeaseState, error) {
		return queryCosmosLeaseSnapshot(pollCtx, writerLeaseContainer, workloadName)
	}
	leaseCount := waitForLiveCFPBaseline(t, ctx, 45*time.Second, fetchCosmosLeases)
	t.Logf("cosmos lease-container baseline ready: leases=%d", leaseCount)

	// Wave 1: creates across distinct PKs, followed by replaces once creates are delivered.
	wave1Count := min(max(24, leaseCount*6), 60)
	wave1Docs := make([]liveCFPSeededDoc, 0, wave1Count)
	wave1ByID := make(map[string]liveCFPSeededDoc, wave1Count)
	wantWave1Creates := make(map[string]int, wave1Count)
	for i := range wave1Count {
		id := fmt.Sprintf("%sw1-%03d", docPrefix, i)
		doc := seedLiveCFPDocument(t, ctx, writerContainer, pkField, id, 1, "wave1", cleanupTracker)
		wave1Docs = append(wave1Docs, doc)
		wave1ByID[id] = doc
		wantWave1Creates[id] = 1
	}

	tracker.waitForVersions(t, ctx, 60*time.Second, wantWave1Creates, "")

	wantWave1Replaces := make(map[string]int)
	for i := 0; i < len(wave1Docs); i += 3 {
		doc := wave1Docs[i]
		replaceLiveCFPDocument(t, ctx, writerContainer, pkField, doc, 2, "wave1-replace")
		wantWave1Replaces[doc.id] = 2
	}
	tracker.waitForVersions(t, ctx, 60*time.Second, wantWave1Replaces, "")

	w1Wave1 := tracker.workerDeliveryCount("worker-1")
	w2Wave1 := tracker.workerDeliveryCount("worker-2")
	t.Logf("cosmos wave1 deliveries: leases=%d worker-1=%d worker-2=%d", leaseCount, w1Wave1, w2Wave1)
	if leaseCount >= 2 {
		require.Positive(t, w1Wave1, "worker-1 must participate in Wave 1 when container has >= 2 physical partitions")
		require.Positive(t, w2Wave1, "worker-2 must participate in Wave 1 when container has >= 2 physical partitions")
	} else {
		require.Positive(t, w1Wave1+w2Wave1, "at least one worker must deliver Wave 1 changes")
	}

	// Capture items handled by worker-2 in Wave 1 so Wave 2 targets worker-2's former partitions.
	worker2Wave1IDs := tracker.workerDeliveredIDs("worker-2")

	// Gracefully stop Worker 2; Worker 1 must take over its released leases.
	liveNoError(t, "stop worker-2", worker2.Stop(ctx))
	tracker.markStopped("worker-2")

	// Wave 2: replace documents from worker-2's former partitions plus create new multi-PK items.
	wantWave2 := make(map[string]int)
	replacedForTakeover := 0
	for _, id := range worker2Wave1IDs {
		if replacedForTakeover >= 4 {
			break
		}
		if doc, ok := wave1ByID[id]; ok {
			replaceLiveCFPDocument(t, ctx, writerContainer, pkField, doc, 3, "wave2-takeover")
			wantWave2[doc.id] = 3
			replacedForTakeover++
		}
	}
	if replacedForTakeover == 0 && len(wave1Docs) > 0 {
		doc := wave1Docs[0]
		replaceLiveCFPDocument(t, ctx, writerContainer, pkField, doc, 3, "wave2-takeover")
		wantWave2[doc.id] = 3
	}

	const wave2CreateCount = 12
	for i := range wave2CreateCount {
		id := fmt.Sprintf("%sw2-%03d", docPrefix, i)
		seedLiveCFPDocument(t, ctx, writerContainer, pkField, id, 1, "wave2", cleanupTracker)
		wantWave2[id] = 1
	}

	// Worker 1 alone must take over and deliver 100% of Wave 2.
	tracker.waitForVersions(t, ctx, 60*time.Second, wantWave2, "worker-1")
	require.Zero(t, tracker.callbacksAfterStopCount("worker-2"), "stopped worker-2 must not invoke callbacks")

	// Verify Worker 1 now owns all leases in the Cosmos lease container.
	require.Eventually(t, func() bool {
		leases, err := fetchCosmosLeases(ctx)
		if err != nil || len(leases) != leaseCount {
			return false
		}
		for _, lease := range leases {
			if lease.owner != "worker-1" {
				return false
			}
		}
		return true
	}, 20*time.Second, 250*time.Millisecond, "worker-1 must own all %d leases after worker-2 stops", leaseCount)

	liveNoError(t, "stop worker-1", worker1.Stop(ctx))
	liveNoError(t, "close worker-1", worker1.Close())
	liveNoError(t, "close worker-2", worker2.Close())

	leases, err := fetchCosmosLeases(ctx)
	liveNoError(t, "read final cosmos leases", err)
	require.Len(t, leases, leaseCount)
	for _, lease := range leases {
		require.Empty(t, lease.owner, "lease %q must be released after both workers stop", lease.id)
	}
}

func newLiveCFPClient(t *testing.T, ctx context.Context, endpoint string) *azcosmos.Client {
	t.Helper()
	key := os.Getenv("AZCOSMOS_KEY")
	if key == "" {
		return newLiveClient(t, ctx, endpoint)
	}
	cred, err := azcosmos.NewKeyCredential(key)
	liveNoError(t, "create account-key credential", err)
	timeout := 20 * time.Second
	shared, err := azcosmos.NewRuntime(&azcosmos.RuntimeOptions{
		Operation: azcosmos.OperationOptions{EndToEndTimeout: &timeout},
	})
	liveNoError(t, "create isolated runtime", err)
	t.Cleanup(func() { liveNoError(t, "close runtime", shared.Close()) })

	setupCtx, setupCancel := context.WithTimeout(ctx, 30*time.Second)
	defer setupCancel()
	client, err := azcosmos.NewClientWithKey(setupCtx, endpoint, cred, &azcosmos.ClientOptions{Runtime: shared})
	liveNoError(t, "initialize key-auth client", err)
	t.Cleanup(func() { liveNoError(t, "close client", client.Close()) })
	return client
}

func openLiveCFPMonitoredContainer(t *testing.T, ctx context.Context, client *azcosmos.Client, databaseID, containerID string) (*azcosmos.ContainerClient, string) {
	t.Helper()
	container, err := client.NewContainer(ctx, databaseID, containerID)
	liveNoError(t, "open monitored container", err)
	metadata, err := container.Read(ctx, nil)
	liveNoError(t, "read monitored container metadata", err)
	paths := metadata.ContainerProperties.PartitionKeyDefinition.Paths
	require.Len(t, paths, 1, "monitored container must use a single partition key path")
	pkField := strings.TrimPrefix(paths[0], "/")
	require.True(t, strings.HasPrefix(paths[0], "/") && pkField != "" && !strings.Contains(pkField, "/"),
		"monitored container partition key path %q must be a top-level property", paths[0])
	return container, pkField
}

func openLiveCFPLeaseContainer(t *testing.T, ctx context.Context, client *azcosmos.Client, databaseID, leaseContainerID string) *azcosmos.ContainerClient {
	t.Helper()
	container, err := client.NewContainer(ctx, databaseID, leaseContainerID)
	liveNoError(t, "open lease container", err)
	metadata, err := container.Read(ctx, nil)
	liveNoError(t, "read lease container metadata", err)
	require.Equal(t, []string{"/id"}, metadata.ContainerProperties.PartitionKeyDefinition.Paths,
		"lease container must be partitioned on /id")
	return container
}

func liveCFPRandomHex(t *testing.T, numBytes int) string {
	t.Helper()
	buf := make([]byte, numBytes)
	_, err := rand.Read(buf)
	liveNoError(t, "generate random test identifier", err)
	return hex.EncodeToString(buf)
}

type liveCFPSeededDoc struct {
	id string
	pk string
}

type liveCFPDocCleanup struct {
	mu   sync.Mutex
	docs []liveCFPSeededDoc
}

func newLiveCFPDocCleanup(t *testing.T, container *azcosmos.ContainerClient) *liveCFPDocCleanup {
	t.Helper()
	tracker := &liveCFPDocCleanup{}
	t.Cleanup(func() {
		tracker.mu.Lock()
		docs := append([]liveCFPSeededDoc(nil), tracker.docs...)
		tracker.mu.Unlock()
		if len(docs) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sem := make(chan struct{}, 8)
		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error
		for _, doc := range docs {
			wg.Add(1)
			sem <- struct{}{}
			go func(d liveCFPSeededDoc) {
				defer wg.Done()
				defer func() { <-sem }()
				_, err := container.DeleteItem(ctx, azcosmos.NewPartitionKeyString(d.pk), d.id, nil)
				var serviceErr *azcosmos.Error
				if errors.As(err, &serviceErr) && serviceErr.Code == azcosmos.CodeNotFound {
					return
				}
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
				}
			}(doc)
		}
		wg.Wait()
		liveNoError(t, "clean up live CFP test documents", firstErr)
	})
	return tracker
}

func (c *liveCFPDocCleanup) track(doc liveCFPSeededDoc) {
	c.mu.Lock()
	c.docs = append(c.docs, doc)
	c.mu.Unlock()
}

func encodeLiveCFPDocument(t *testing.T, pkField, id, pk string, version int, wave string) json.RawMessage {
	t.Helper()
	payload := map[string]any{
		"id":      id,
		"version": version,
		"wave":    wave,
	}
	if pkField != "id" {
		payload[pkField] = pk
	}
	raw, err := json.Marshal(payload)
	liveNoError(t, "encode live CFP document", err)
	return json.RawMessage(raw)
}

func seedLiveCFPDocument(
	t *testing.T,
	ctx context.Context,
	container *azcosmos.ContainerClient,
	pkField, id string,
	version int,
	wave string,
	cleanup *liveCFPDocCleanup,
) liveCFPSeededDoc {
	t.Helper()
	pk := id
	doc := liveCFPSeededDoc{id: id, pk: pk}
	// Track before submission so even a cancelled/failed create that committed gets cleaned up.
	cleanup.track(doc)
	body := encodeLiveCFPDocument(t, pkField, id, pk, version, wave)
	_, err := container.CreateItem(ctx, azcosmos.NewPartitionKeyString(pk), id, body, nil)
	liveNoError(t, "create live CFP test item", err)
	return doc
}

func replaceLiveCFPDocument(
	t *testing.T,
	ctx context.Context,
	container *azcosmos.ContainerClient,
	pkField string,
	doc liveCFPSeededDoc,
	version int,
	wave string,
) {
	t.Helper()
	body := encodeLiveCFPDocument(t, pkField, doc.id, doc.pk, version, wave)
	_, err := container.ReplaceItem(ctx, azcosmos.NewPartitionKeyString(doc.pk), doc.id, body, nil)
	liveNoError(t, "replace live CFP test item", err)
}

type liveCFPPayload struct {
	ID      string `json:"id"`
	Version int    `json:"version"`
}

func decodeLiveCFPDocument(raw json.RawMessage) (string, int, bool) {
	if env, err := azcosmos.DecodeChangeFeedItem[liveCFPPayload](raw); err == nil && env.Current != nil && env.Current.ID != "" {
		return env.Current.ID, env.Current.Version, true
	}
	var plain liveCFPPayload
	if err := json.Unmarshal(raw, &plain); err == nil && plain.ID != "" {
		return plain.ID, plain.Version, true
	}
	return "", 0, false
}

type liveCFPTracker struct {
	prefix string

	mu                 sync.Mutex
	maxVersion         map[string]int
	workerMaxVersion   map[string]map[string]int
	workerDeliveries   map[string]int
	workerIDs          map[string]map[string]struct{}
	stoppedWorkers     map[string]bool
	callbacksAfterStop map[string]int
	updateCh           chan struct{}
}

func newLiveCFPTracker(prefix string) *liveCFPTracker {
	return &liveCFPTracker{
		prefix:             prefix,
		maxVersion:         make(map[string]int),
		workerMaxVersion:   make(map[string]map[string]int),
		workerDeliveries:   make(map[string]int),
		workerIDs:          make(map[string]map[string]struct{}),
		stoppedWorkers:     make(map[string]bool),
		callbacksAfterStop: make(map[string]int),
		updateCh:           make(chan struct{}, 1),
	}
}

func (tr *liveCFPTracker) handler(workerName string) azcosmos.ChangeFeedHandler {
	return func(_ context.Context, _ string, items []json.RawMessage) error {
		tr.mu.Lock()
		if tr.stoppedWorkers[workerName] {
			tr.callbacksAfterStop[workerName]++
		}
		matched := false
		for _, raw := range items {
			id, version, ok := decodeLiveCFPDocument(raw)
			if !ok || !strings.HasPrefix(id, tr.prefix) {
				continue
			}
			matched = true
			if version > tr.maxVersion[id] {
				tr.maxVersion[id] = version
			}
			perWorker := tr.workerMaxVersion[workerName]
			if perWorker == nil {
				perWorker = make(map[string]int)
				tr.workerMaxVersion[workerName] = perWorker
			}
			if version > perWorker[id] {
				perWorker[id] = version
			}
			tr.workerDeliveries[workerName]++
			ids := tr.workerIDs[workerName]
			if ids == nil {
				ids = make(map[string]struct{})
				tr.workerIDs[workerName] = ids
			}
			ids[id] = struct{}{}
		}
		tr.mu.Unlock()

		if matched {
			select {
			case tr.updateCh <- struct{}{}:
			default:
			}
		}
		return nil
	}
}

func (tr *liveCFPTracker) markStopped(workerName string) {
	tr.mu.Lock()
	tr.stoppedWorkers[workerName] = true
	tr.mu.Unlock()
}

func (tr *liveCFPTracker) callbacksAfterStopCount(workerName string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.callbacksAfterStop[workerName]
}

func (tr *liveCFPTracker) workerDeliveryCount(workerName string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.workerDeliveries[workerName]
}

func (tr *liveCFPTracker) workerDeliveredIDs(workerName string) []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ids := tr.workerIDs[workerName]
	out := make([]string, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	return out
}

// waitForVersions waits until every item in want reaches at least its expected version. When
// requiredWorker is non-empty, the version must have been observed specifically by that worker.
func (tr *liveCFPTracker) waitForVersions(t *testing.T, ctx context.Context, timeout time.Duration, want map[string]int, requiredWorker string) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	satisfied := func() (int, int) {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		versions := tr.maxVersion
		if requiredWorker != "" {
			versions = tr.workerMaxVersion[requiredWorker]
		}
		done := 0
		for id, minVer := range want {
			if versions != nil && versions[id] >= minVer {
				done++
			}
		}
		return done, len(want)
	}

	for {
		done, total := satisfied()
		if done == total {
			return
		}
		select {
		case <-tr.updateCh:
		case <-deadline.C:
			done, total = satisfied()
			t.Fatalf("timed out after %s waiting for change feed deliveries (worker=%q): %d/%d items reached expected versions",
				timeout, requiredWorker, done, total)
		case <-ctx.Done():
			liveNoError(t, "wait for change feed deliveries", ctx.Err())
		}
	}
}

type liveLeaseState struct {
	id                string
	owner             string
	continuationToken string
}

type observingInMemoryLeaseStore struct {
	*azcosmos.InMemoryLeaseStore
	workloadPrefix string

	mu          sync.Mutex
	workloadKey string
}

func newObservingInMemoryLeaseStore(workloadPrefix string) *observingInMemoryLeaseStore {
	return &observingInMemoryLeaseStore{
		InMemoryLeaseStore: azcosmos.NewInMemoryLeaseStore(),
		workloadPrefix:     workloadPrefix,
	}
}

func (s *observingInMemoryLeaseStore) Create(ctx context.Context, workloadKey, id string, payload []byte) (azcosmos.CreateOutcome, error) {
	if strings.HasPrefix(workloadKey, s.workloadPrefix) {
		s.mu.Lock()
		s.workloadKey = workloadKey
		s.mu.Unlock()
	}
	return s.InMemoryLeaseStore.Create(ctx, workloadKey, id, payload)
}

func (s *observingInMemoryLeaseStore) snapshot(ctx context.Context) ([]liveLeaseState, error) {
	s.mu.Lock()
	workloadKey := s.workloadKey
	s.mu.Unlock()
	if workloadKey == "" {
		return nil, nil
	}
	page, err := s.List(ctx, workloadKey, "", 0)
	if err != nil {
		return nil, err
	}
	var leases []liveLeaseState
	for _, rec := range page.Records {
		if rec.ID == ".info" || rec.ID == ".lock" {
			continue
		}
		var doc struct {
			Owner             string `json:"owner"`
			ContinuationToken string `json:"continuation_token"`
		}
		if err := json.Unmarshal(rec.Payload, &doc); err != nil {
			return nil, err
		}
		leases = append(leases, liveLeaseState{
			id:                rec.ID,
			owner:             doc.Owner,
			continuationToken: doc.ContinuationToken,
		})
	}
	return leases, nil
}

func queryCosmosLeaseSnapshot(ctx context.Context, leaseContainer *azcosmos.ContainerClient, workloadName string) ([]liveLeaseState, error) {
	query, err := azcosmos.NewQuery(
		`SELECT c.recordId, c.payload.owner AS owner, c.payload.continuation_token AS continuationToken FROM c WHERE STARTSWITH(c.workloadKey, @prefix)`,
	).WithParameter("@prefix", workloadName+"_")
	if err != nil {
		return nil, err
	}
	type leaseRow struct {
		RecordID          string `json:"recordId"`
		Owner             string `json:"owner"`
		ContinuationToken string `json:"continuationToken"`
	}
	pager := leaseContainer.NewQueryItemsPager[leaseRow](query, azcosmos.NewFeedScopeForFullContainer(), nil)
	defer func() { _ = pager.Close() }()

	var leases []liveLeaseState
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, row := range page.Items {
			if row.RecordID == ".info" || row.RecordID == ".lock" || row.RecordID == "" {
				continue
			}
			leases = append(leases, liveLeaseState{
				id:                row.RecordID,
				owner:             row.Owner,
				continuationToken: row.ContinuationToken,
			})
		}
	}
	return leases, nil
}

func cleanupCosmosLeaseDocs(t *testing.T, leaseContainer *azcosmos.ContainerClient, workloadName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	query, err := azcosmos.NewQuery(`SELECT c.id FROM c WHERE STARTSWITH(c.workloadKey, @prefix)`).
		WithParameter("@prefix", workloadName+"_")
	if err != nil {
		t.Logf("cleanup lease docs query build error: %s", liveErrorSummary(err))
		return
	}
	type idRow struct {
		ID string `json:"id"`
	}
	pager := leaseContainer.NewQueryItemsPager[idRow](query, azcosmos.NewFeedScopeForFullContainer(), nil)
	defer func() { _ = pager.Close() }()

	var ids []string
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			t.Logf("cleanup lease docs query error: %s", liveErrorSummary(err))
			return
		}
		for _, row := range page.Items {
			if row.ID != "" {
				ids = append(ids, row.ID)
			}
		}
	}
	for _, id := range ids {
		_, err := leaseContainer.DeleteItem(ctx, azcosmos.NewPartitionKeyString(id), id, nil)
		var serviceErr *azcosmos.Error
		if errors.As(err, &serviceErr) && serviceErr.Code == azcosmos.CodeNotFound {
			continue
		}
		if err != nil {
			t.Logf("cleanup lease doc error: %s", liveErrorSummary(err))
		}
	}
}

// waitForLiveCFPBaseline waits until bootstrap has created all leases, every lease has established
// its StartFromNow continuation token and an active owner, and on multi-partition containers both
// workers have balanced ownership (at least min(leases/2, 2) leases each).
func waitForLiveCFPBaseline(
	t *testing.T,
	ctx context.Context,
	timeout time.Duration,
	fetch func(context.Context) ([]liveLeaseState, error),
) int {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	var lastCount int
	var lastOwners map[string]int
	var lastErr error
	for {
		leases, err := fetch(ctx)
		lastErr = err
		if err == nil && len(leases) > 0 {
			lastCount = len(leases)
			allReady := true
			owners := make(map[string]int)
			for _, lease := range leases {
				if lease.owner == "" || lease.continuationToken == "" {
					allReady = false
					break
				}
				owners[lease.owner]++
			}
			lastOwners = owners
			if allReady {
				if len(leases) < 2 {
					return len(leases)
				}
				minTarget := min(len(leases)/2, 2)
				if len(owners) >= 2 {
					balanced := true
					for _, count := range owners {
						if count < minTarget {
							balanced = false
							break
						}
					}
					if balanced {
						return len(leases)
					}
				}
			}
		}

		select {
		case <-ticker.C:
		case <-deadline.C:
			if lastErr != nil {
				t.Fatalf("timed out after %s waiting for CFP baseline readiness (leases=%d owners=%v lastErr=%s)",
					timeout, lastCount, lastOwners, liveErrorSummary(lastErr))
			}
			t.Fatalf("timed out after %s waiting for CFP baseline readiness (leases=%d owners=%v)",
				timeout, lastCount, lastOwners)
		case <-ctx.Done():
			liveNoError(t, "wait for CFP baseline readiness", ctx.Err())
		}
	}
}
