// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//go:build cgo && ((darwin && !ios && arm64) || (linux && !android && amd64))

package azcosmos

/*
#include <stddef.h>
#include "azurecosmosdriver.h"

#define COSMOS_ASSERT_OFFSET(type, field, expected) \
	_Static_assert(offsetof(type, field) == expected, #type "." #field " ABI offset changed")

_Static_assert(sizeof(cosmos_status_code_t) == 4, "cosmos_status_code_t must remain 32-bit");
_Static_assert((cosmos_status_code_t)-1 < 0, "cosmos_status_code_t must remain signed");
_Static_assert(COSMOS_OPERATION_KIND_CREATE_ITEM == 19, "create-item operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_READ_ITEM == 20, "read-item operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_UPSERT_ITEM == 21, "upsert-item operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_REPLACE_ITEM == 22, "replace-item operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_DELETE_ITEM == 23, "delete-item operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_PATCH_ITEM == 24, "patch-item operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_CREATE_DATABASE == 1, "create-database operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_READ_DATABASE == 7, "read-database operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_DELETE_DATABASE == 8, "delete-database operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_CREATE_CONTAINER == 9, "create-container operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_READ_CONTAINER == 12, "read-container operation discriminant changed");
_Static_assert(COSMOS_OPERATION_KIND_DELETE_CONTAINER == 14, "delete-container operation discriminant changed");
_Static_assert(COSMOS_PRECONDITION_KIND_NONE == 0, "no-precondition discriminant changed");
_Static_assert(COSMOS_PRECONDITION_KIND_IF_MATCH == 1, "if-match precondition discriminant changed");
_Static_assert(COSMOS_PRECONDITION_KIND_IF_NONE_MATCH == 2, "if-none-match precondition discriminant changed");
_Static_assert(COSMOS_PATCH_STRATEGY_UNSET == 0, "unset PATCH strategy discriminant changed");
_Static_assert(COSMOS_PATCH_STRATEGY_AUTO == 1, "automatic PATCH strategy discriminant changed");
_Static_assert(COSMOS_PATCH_STRATEGY_CLIENT_SIDE == 2, "client-side PATCH strategy discriminant changed");
_Static_assert(COSMOS_PATCH_STRATEGY_SERVER_SIDE == 3, "server-side PATCH strategy discriminant changed");
_Static_assert(COSMOS_FAULT_INJECTION_OPERATION_TYPE_READ_ITEM == 1, "read-item fault discriminant changed");
_Static_assert(COSMOS_FAULT_INJECTION_ERROR_TYPE_TOO_MANY_REQUESTS == 2, "throttle fault discriminant changed");
_Static_assert(COSMOS_FAULT_INJECTION_ERROR_TYPE_READ_SESSION_NOT_AVAILABLE == 4, "session fault discriminant changed");

_Static_assert(sizeof(cosmos_string_view_t) == 16, "cosmos_string_view_t ABI size changed");
_Static_assert(_Alignof(cosmos_string_view_t) == 8, "cosmos_string_view_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_string_view_t, data, 0);
COSMOS_ASSERT_OFFSET(cosmos_string_view_t, len, 8);

_Static_assert(sizeof(cosmos_value_payload_t) == 8, "cosmos_value_payload_t ABI size changed");
_Static_assert(_Alignof(cosmos_value_payload_t) == 8, "cosmos_value_payload_t ABI alignment changed");
_Static_assert(sizeof(cosmos_value_t) == 16, "cosmos_value_t ABI size changed");
_Static_assert(_Alignof(cosmos_value_t) == 8, "cosmos_value_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_value_t, payload, 8);

_Static_assert(sizeof(cosmos_partition_key_component_value_t) == 16, "partition-key value ABI size changed");
_Static_assert(_Alignof(cosmos_partition_key_component_value_t) == 8, "partition-key value ABI alignment changed");
_Static_assert(sizeof(cosmos_partition_key_component_t) == 24, "partition-key component ABI size changed");
_Static_assert(_Alignof(cosmos_partition_key_component_t) == 8, "partition-key component ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_partition_key_component_t, value, 8);

_Static_assert(sizeof(cosmos_completion_queue_options_t) == 12, "completion-queue options ABI size changed");
_Static_assert(_Alignof(cosmos_completion_queue_options_t) == 4, "completion-queue options ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_completion_queue_options_t, include_error_details, 8);

_Static_assert(sizeof(cosmos_runtime_options_t) == 72, "runtime options ABI size changed");
_Static_assert(_Alignof(cosmos_runtime_options_t) == 8, "runtime options ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_runtime_options_t, correlation_id, 8);
COSMOS_ASSERT_OFFSET(cosmos_runtime_options_t, user_agent_suffix, 24);
COSMOS_ASSERT_OFFSET(cosmos_runtime_options_t, wrapping_sdk_identifier, 40);
COSMOS_ASSERT_OFFSET(cosmos_runtime_options_t, cpu_refresh_interval_ms, 56);
COSMOS_ASSERT_OFFSET(cosmos_runtime_options_t, operation_options, 64);

_Static_assert(sizeof(cosmos_operation_options_t) == 136, "operation options ABI size changed");
_Static_assert(_Alignof(cosmos_operation_options_t) == 8, "operation options ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, max_failover_retry_count, 16);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, max_session_retry_count, 24);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, end_to_end_timeout_ms, 32);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, endpoint_unavailability_ttl_ms, 40);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, excluded_regions, 48);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, excluded_regions_len, 56);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, custom_headers, 64);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, binary_encoding_request_text_response, 81);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, throughput_bucket, 88);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, priority_level, 96);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, max_throttle_retry_count, 104);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, max_throttle_retry_wait_time_ms, 112);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, hedging_enabled, 120);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, availability_strategy, 124);
COSMOS_ASSERT_OFFSET(cosmos_operation_options_t, hedge_threshold_ms, 128);

_Static_assert(sizeof(cosmos_driver_options_config_t) == 24, "driver options ABI size changed");
_Static_assert(_Alignof(cosmos_driver_options_config_t) == 8, "driver options ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_driver_options_config_t, preferred_regions_len, 8);
COSMOS_ASSERT_OFFSET(cosmos_driver_options_config_t, operation_options, 16);

_Static_assert(sizeof(cosmos_completion_t) == 112, "cosmos_completion_t ABI size changed");
_Static_assert(_Alignof(cosmos_completion_t) == 8, "cosmos_completion_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_completion_t, outcome, 0);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, status, 4);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, user_data, 8);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, http_status_code, 16);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, is_from_wire, 18);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, message, 24);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, headers, 48);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, headers_len, 56);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, body, 64);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, body_len, 72);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, diagnostics, 80);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, driver, 88);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, container, 96);
COSMOS_ASSERT_OFFSET(cosmos_completion_t, backing, 104);

_Static_assert(sizeof(cosmos_operation_request_t) == 232, "cosmos_operation_request_t ABI size changed");
_Static_assert(_Alignof(cosmos_operation_request_t) == 8, "cosmos_operation_request_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, kind, 0);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, account, 8);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, database, 16);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, container, 24);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, item_id, 32);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, partition_key_components, 72);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, partition_key_len, 80);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, body, 96);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, body_len, 104);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, session_token, 112);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, max_item_count, 160);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, precondition_kind, 172);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, precondition_etag, 176);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, options, 192);
COSMOS_ASSERT_OFFSET(cosmos_operation_request_t, options_snapshot, 224);

_Static_assert(sizeof(cosmos_cursor_request_t) == 280, "cursor request ABI size changed");
COSMOS_ASSERT_OFFSET(cosmos_cursor_request_t, operation, 8);
COSMOS_ASSERT_OFFSET(cosmos_cursor_request_t, reserved, 264);
_Static_assert(sizeof(cosmos_cursor_completion_t) == 176, "cursor completion ABI size changed");
COSMOS_ASSERT_OFFSET(cosmos_cursor_completion_t, common, 8);
COSMOS_ASSERT_OFFSET(cosmos_cursor_completion_t, result_kind, 120);
COSMOS_ASSERT_OFFSET(cosmos_cursor_completion_t, body_kind, 124);
COSMOS_ASSERT_OFFSET(cosmos_cursor_completion_t, items, 128);
COSMOS_ASSERT_OFFSET(cosmos_cursor_completion_t, checkpoint, 144);
COSMOS_ASSERT_OFFSET(cosmos_cursor_completion_t, cursor, 160);

_Static_assert(COSMOS_CFP_FEED_MODE_LATEST_VERSION == 0, "CFP latest-version mode discriminant changed");
_Static_assert(COSMOS_CFP_FEED_MODE_ALL_VERSIONS_AND_DELETES == 1, "CFP AVAD mode discriminant changed");
_Static_assert(COSMOS_CFP_CHECKPOINT_POLICY_DEFERRED == 0, "CFP deferred checkpoint policy discriminant changed");
_Static_assert(COSMOS_CFP_CHECKPOINT_POLICY_EAGER == 1, "CFP eager checkpoint policy discriminant changed");
_Static_assert(COSMOS_CFP_START_FROM_DEFAULT == 0, "CFP default start-from discriminant changed");
_Static_assert(COSMOS_CFP_START_FROM_BEGINNING == 1, "CFP beginning start-from discriminant changed");
_Static_assert(COSMOS_CFP_START_FROM_NOW == 2, "CFP now start-from discriminant changed");
_Static_assert(COSMOS_CFP_START_FROM_POINT_IN_TIME == 3, "CFP point-in-time start-from discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_KIND_VALIDATE == 0, "CFP lease validate op discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_KIND_READ == 1, "CFP lease read op discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_KIND_LIST == 2, "CFP lease list op discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_KIND_CREATE == 3, "CFP lease create op discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_KIND_REPLACE == 4, "CFP lease replace op discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_KIND_DELETE == 5, "CFP lease delete op discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_OUTCOME_OK == 0, "CFP lease ok outcome discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_OUTCOME_ALREADY_EXISTS == 1, "CFP lease already-exists outcome discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_OUTCOME_CONCURRENCY_MISMATCH == 2, "CFP lease concurrency-mismatch outcome discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_OUTCOME_NOT_FOUND == 3, "CFP lease not-found outcome discriminant changed");
_Static_assert(COSMOS_CFP_LEASE_OP_OUTCOME_ERROR == 4, "CFP lease error outcome discriminant changed");

_Static_assert(sizeof(cosmos_cfp_config_t) == 128, "cosmos_cfp_config_t ABI size changed");
_Static_assert(_Alignof(cosmos_cfp_config_t) == 8, "cosmos_cfp_config_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, workload_name, 0);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, worker_name, 16);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, feed_mode, 32);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, checkpoint_policy, 36);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, deferred_checkpoint_interval_ms, 40);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, start_from, 48);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, start_time, 56);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, feed_poll_delay_ms, 72);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, lease_renew_interval_ms, 80);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, lease_expiration_interval_ms, 88);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, max_item_count, 96);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, poller_count, 100);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, lease_acquire_interval_ms, 104);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, min_scale_count, 112);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, max_scale_count, 116);
COSMOS_ASSERT_OFFSET(cosmos_cfp_config_t, max_leases_to_acquire_per_cycle, 120);

_Static_assert(sizeof(cosmos_cfp_item_bytes_t) == 16, "cosmos_cfp_item_bytes_t ABI size changed");
_Static_assert(_Alignof(cosmos_cfp_item_bytes_t) == 8, "cosmos_cfp_item_bytes_t ABI alignment changed");
_Static_assert(sizeof(cosmos_cfp_batch_t) == 48, "cosmos_cfp_batch_t ABI size changed");
_Static_assert(_Alignof(cosmos_cfp_batch_t) == 8, "cosmos_cfp_batch_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_cfp_batch_t, lease_token, 0);
COSMOS_ASSERT_OFFSET(cosmos_cfp_batch_t, items, 16);
COSMOS_ASSERT_OFFSET(cosmos_cfp_batch_t, items_len, 24);
COSMOS_ASSERT_OFFSET(cosmos_cfp_batch_t, payload, 32);
COSMOS_ASSERT_OFFSET(cosmos_cfp_batch_t, payload_len, 40);

_Static_assert(sizeof(cosmos_cfp_lease_op_t) == 112, "cosmos_cfp_lease_op_t ABI size changed");
_Static_assert(_Alignof(cosmos_cfp_lease_op_t) == 8, "cosmos_cfp_lease_op_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, op_id, 0);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, kind, 8);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, workload_key, 16);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, id, 32);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, expected_concurrency_token, 48);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, continuation, 64);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, limit, 80);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, payload, 88);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, payload_len, 96);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_t, remaining_budget_ms, 104);

_Static_assert(sizeof(cosmos_cfp_lease_record_t) == 48, "cosmos_cfp_lease_record_t ABI size changed");
_Static_assert(_Alignof(cosmos_cfp_lease_record_t) == 8, "cosmos_cfp_lease_record_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_record_t, id, 0);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_record_t, concurrency_token, 16);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_record_t, payload, 32);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_record_t, payload_len, 40);

_Static_assert(sizeof(cosmos_cfp_lease_op_result_t) == 88, "cosmos_cfp_lease_op_result_t ABI size changed");
_Static_assert(_Alignof(cosmos_cfp_lease_op_result_t) == 8, "cosmos_cfp_lease_op_result_t ABI alignment changed");
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, outcome, 0);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, concurrency_token, 8);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, records, 24);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, records_len, 32);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, continuation, 40);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, error_is_transient, 56);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, error_write_not_applied, 57);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, error_retry_after_ms, 64);
COSMOS_ASSERT_OFFSET(cosmos_cfp_lease_op_result_t, error_message, 72);
*/
import "C"

// This file carries the cgo directives for the whole package. They are declared once here rather
// than repeated in each file that imports "C", because cgo unions the directives across the
// package: repeating them means every file has to be kept in step, and a file that drifts is a
// link error rather than a compile error.
//
// Target-specific external modules carry the archives and system-linker flags. The conditionally
// imported internal packages compile the Go token callback shim for the same target. Keeping both
// behind root-package constraints matters because Go treats ios as darwin and android as linux.
