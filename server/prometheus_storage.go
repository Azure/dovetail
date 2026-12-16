// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import "time"

func renderRevision(w *metricWriter, s RevisionSnapshot) {
	w.gauge("revision", "Current store revision.", float64(s.Revision))
	w.gauge("compacted_revision", "Logical compaction revision.", float64(s.CompactedRevision))
	w.gauge("max_committed_revision", "Highest committed revision reported by the store.", float64(s.MaxCommittedRevision))
	w.gauge("visible_revision", "Revision visible to local readers.", float64(s.VisibleRevision))
	if s.watcherCapPresent {
		w.gauge("watcher_cap_revision", "Inclusive local watcher bound on automatic compaction.", float64(s.WatcherCapRevision))
	}

	// Fenced compaction does not maintain the legacy phase or cleanup cursor.
	w.counter("compaction_deleted_rows_total", "Event rows deleted by compaction.", float64(s.CompactionDeleted))
	w.gauge("compaction_selection_batch", "Smallest selection batch size across compaction streams.", float64(s.CompactionSelectionBatch))
	w.gauge("compaction_selection_timeouts", "Maximum consecutive selection timeouts across compaction streams.", float64(s.CompactionSelectionTimeouts))
	w.counter("compaction_map_fallbacks_total", "Compaction passes using per-batch probes after a first-successor map failure.", float64(s.CompactionMapFallbacks))

	if !s.rangePartitioned {
		return
	}
	w.gauge("kv_events_live_partitions", "Live event partitions.", float64(s.KVEventsLivePartitions))
	w.gauge("kv_events_horizon_headroom", "Revisions remaining before reservations reach the partition horizon.", float64(s.KVEventsHorizonHeadroom))
	w.gauge("kv_events_filled_partitions", "Event partitions reached by revision reservations.", float64(s.KVEventsFilledParts))
	w.gauge("kv_events_backlog_partitions", "Filled event partitions below compaction awaiting retirement.", float64(s.KVEventsBacklogParts))
	w.counter("kv_events_horizon_stalls_total", "Revision reservation stalls at the partition horizon.", float64(s.KVEventsHorizonStalls))
	w.counter("kv_events_partitions_created_total", "Event partitions created.", float64(s.KVEventsPartitionsMade))
	w.counter("kv_events_partition_failures_total", "Partition maintenance failures.", float64(s.KVEventsPartitionErrors))
	w.gauge("kv_events_partition_consecutive_failures", "Consecutive partition maintenance failures.", float64(s.KVEventsPartitionStreak))
	w.counter("kv_events_partitions_moved_total", "Partitions whose surviving rows were moved.", float64(s.KVEventsMoved))
	w.counter("kv_events_survivors_moved_total", "Surviving event rows moved.", float64(s.KVEventsRowsMoved))
	w.gauge("kv_events_survivor_ratio", "Estimated fraction of rows surviving the last move.", float64(s.KVEventsSurvivorPermill)/1000)
	w.gauge("kv_events_survivor_move_seconds", "Duration of the last survivor move.", float64(s.KVEventsMoveMs)/1000)
	w.counter("kv_events_partitions_retired_total", "Event partitions detached and dropped.", float64(s.KVEventsRetired))
	w.gauge("kv_events_retirement_seconds", "Duration of the last partition retirement.", float64(s.KVEventsRetireMs)/1000)
	w.gauge("kv_events_detach_wait_seconds", "Time spent waiting for detach in the last retirement.", float64(s.KVEventsDetachWaitMs)/1000)
	w.counter("kv_events_retirement_failures_total", "Partition retirement failures.", float64(s.KVEventsRetireErrors))
	w.gauge("kv_events_survivor_move_chunk_keys", "Current survivor move chunk size in keys.", float64(s.KVEventsMoveChunkKeys))
	w.counter("kv_events_survivor_move_chunk_timeouts_total", "Survivor move chunk timeouts.", float64(s.KVEventsMoveTimeouts))
}

func renderReadPipeline(w *metricWriter, s ReadPipelineSnapshot) {
	w.gauge("range_lifecycle_active", "Active Range encoding lifecycles.", float64(s.RangeLifecycleActive))
	w.gauge("range_lifecycle_waiters", "Range requests waiting for lifecycle admission.", float64(s.RangeLifecycleWaiters))
	w.gauge("range_encoded_bytes", "Buffer capacity held by published Range responses.", float64(s.RangeEncodedBytes))
	w.gauge("range_reserved_bytes", "Bytes reserved against the Range encoding budget.", float64(s.RangeReservedBytes))
	w.gauge("range_encoded_waiters", "Range requests waiting for the encoding byte budget.", float64(s.RangeEncodedWaiters))
	w.counter("range_encoding_budget_retries_total", "Range encoding retries due to the byte budget.", float64(s.RangeEncodingBudgetRetries))
	w.counter("range_encoding_cancellations_total", "Range encoding cancellations.", float64(s.RangeEncodingCancellations))
	w.counter("range_encoding_failures_total", "Range encoding failures.", float64(s.RangeEncodingFailures))
	w.counter("range_encoding_attempts_total", "Range encoding attempts.", float64(s.RangeEncodingAttempts))
	w.counter("range_encoding_successes_total", "Successful Range encodings.", float64(s.RangeEncodingSuccesses))
	w.counter("range_encoding_fallbacks_total", "Range encoding fallbacks.", float64(s.RangeEncodingFallbacks))
	w.counter("range_encoding_logical_bytes_total", "Logical bytes in published Range encodings.", float64(s.RangeEncodingLogicalBytes))
	w.counter("range_encoding_final_releases_total", "Final releases of published Range buffers.", float64(s.RangeEncodingFinalReleases))

	w.family("range_count_calls_total", "Exact Range count SQL calls.", "counter")
	w.sample(float64(s.RangeCountCanonicalCalls), "kind", "canonical")
	w.sample(float64(s.RangeCountOtherCalls), "kind", "other")
	w.family("range_count_failures_total", "Failed exact Range count SQL calls.", "counter")
	w.sample(float64(s.RangeCountCanonicalFailures), "kind", "canonical")
	w.sample(float64(s.RangeCountOtherFailures), "kind", "other")
	w.family("range_count_duration_seconds_total", "Time spent in exact Range count SQL calls.", "counter")
	w.sample(float64(s.RangeCountCanonicalDurationNanos)/float64(time.Second), "kind", "canonical")
	w.sample(float64(s.RangeCountOtherDurationNanos)/float64(time.Second), "kind", "other")
	w.family("range_count_result_total", "Sum of key counts returned by exact Range count SQL calls.", "counter")
	w.sample(float64(s.RangeCountCanonicalResultTotal), "kind", "canonical")
	w.sample(float64(s.RangeCountOtherResultTotal), "kind", "other")

	w.gauge("canonical_shadow_enabled", "Whether the canonical prefix shadow is enabled.", boolFloat(s.CanonicalShadowEnabled))
	if !s.CanonicalShadowEnabled {
		return
	}
	w.gauge("canonical_shadow_ready", "Whether a canonical prefix snapshot is ready.", boolFloat(s.CanonicalShadowReady))
	w.gauge("canonical_shadow_generation", "Current shadow generation.", float64(s.CanonicalShadowGeneration))
	w.gauge("canonical_shadow_indexed_revision", "Revision indexed by the published shadow.", float64(s.CanonicalShadowIndexedRevision))
	w.gauge("canonical_shadow_target_revision", "Target revision for shadow publication.", float64(s.CanonicalShadowTargetRevision))
	w.gauge("canonical_shadow_entries", "Entries in the published shadow.", float64(s.CanonicalShadowEntries))
	w.gauge("canonical_shadow_modeled_bytes", "Modeled size of the published shadow.", float64(s.CanonicalShadowModeledBytes))
	w.counter("canonical_shadow_prime_attempts_total", "Shadow priming attempts.", float64(s.CanonicalShadowPrimeAttempts))
	w.counter("canonical_shadow_prime_successes_total", "Successful shadow primes.", float64(s.CanonicalShadowPrimeSuccesses))
	w.counter("canonical_shadow_prime_failures_total", "Failed shadow primes.", float64(s.CanonicalShadowPrimeFailures))
	w.counter("canonical_shadow_prime_duration_seconds_total", "Time spent priming the shadow.", float64(s.CanonicalShadowPrimeDurationNS)/float64(time.Second))
	w.counter("canonical_shadow_committed_transitions_total", "Committed transitions processed by the shadow.", float64(s.CanonicalShadowCommittedTransitions))
	w.counter("canonical_shadow_staged_revisions_total", "Revisions staged for shadow publication.", float64(s.CanonicalShadowStagedRevisions))
	w.counter("canonical_shadow_zero_delta_revisions_total", "Staged revisions with no count change.", float64(s.CanonicalShadowZeroDeltaRevisions))
	w.counter("canonical_shadow_publications_total", "Shadow snapshot publications.", float64(s.CanonicalShadowPublications))
	w.gauge("canonical_shadow_pending_revisions", "Revisions pending shadow publication.", float64(s.CanonicalShadowPendingRevisions))
	w.counter("canonical_shadow_late_outcomes_total", "Late revision outcomes received by the shadow.", float64(s.CanonicalShadowLateOutcomes))
	w.counter("canonical_shadow_conflicting_outcomes_total", "Conflicting revision outcomes received by the shadow.", float64(s.CanonicalShadowConflictingOutcomes))
	w.counter("canonical_shadow_poison_events_total", "Shadow poisoning events.", float64(s.CanonicalShadowPoisonEvents))
	w.counter("canonical_shadow_verify_attempts_total", "Shadow verification attempts.", float64(s.CanonicalShadowVerifyAttempts))
	w.counter("canonical_shadow_verify_matches_total", "Matching shadow verifications.", float64(s.CanonicalShadowVerifyMatches))
	w.counter("canonical_shadow_verify_mismatches_total", "Shadow verification mismatches.", float64(s.CanonicalShadowVerifyMismatches))
	w.counter("canonical_shadow_verify_failures_total", "Shadow verification failures.", float64(s.CanonicalShadowVerifyFailures))
	w.counter("canonical_shadow_verify_duration_seconds_total", "Time spent in successful shadow verifications.", float64(s.CanonicalShadowVerifyDurationNS)/float64(time.Second))
	w.gauge("canonical_shadow_verify_revision", "Last successfully verified shadow revision.", float64(s.CanonicalShadowVerifyRevision))
	w.gauge("canonical_shadow_verify_success_timestamp_seconds", "Unix timestamp of the last successful shadow verification.", float64(s.CanonicalShadowVerifySuccessUnix)/float64(time.Second))
	w.family("canonical_shadow_serving_hits_total", "Counts served from the shadow.", "counter")
	w.sample(float64(s.CanonicalShadowServingCountOnlyHits), "kind", "count_only")
	w.sample(float64(s.CanonicalShadowServingListTotalHits), "kind", "list_total")
	w.family("canonical_shadow_serving_misses_total", "Shadow count misses by reason.", "counter")
	w.sample(float64(s.CanonicalShadowServingMissNil), "reason", "nil")
	w.sample(float64(s.CanonicalShadowServingMissRevision), "reason", "revision")
	w.sample(float64(s.CanonicalShadowServingMissIneligible), "reason", "ineligible")
	w.gauge("canonical_shadow_serving_hit_ratio", "Fraction of shadow count lookups served since startup.", s.CanonicalShadowServingHitRate)
}
