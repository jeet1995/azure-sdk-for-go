// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//go:build !cgo || !((darwin && !ios && arm64) || (linux && !android && amd64))

package azcosmos

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChangeFeedProcessorUnavailableDriverFailsStart(t *testing.T) {
	proc, err := newTestContainer(t).NewChangeFeedProcessor(
		func(context.Context, string, []json.RawMessage) error { return nil },
		(&ChangeFeedProcessorOptions{
			WorkloadName: "poc-workload",
			WorkerName:   "worker-1",
		}).WithCustomLeaseStore(NewInMemoryLeaseStore()),
	)
	require.NoError(t, err)

	err = proc.Start(t.Context())
	var cosmosErr *Error
	require.ErrorAs(t, err, &cosmosErr)
	require.Equal(t, CodeClientError, cosmosErr.Code)
	require.ErrorContains(t, err, "driver")
	require.NoError(t, proc.Close())
}
