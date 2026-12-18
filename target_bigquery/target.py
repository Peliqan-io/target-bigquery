# Copyright (c) 2023 Alex Butler
#
# Permission is hereby granted, free of charge, to any person obtaining a copy of this
# software and associated documentation files (the "Software"), to deal in the Software
# without restriction, including without limitation the rights to use, copy, modify, merge,
# publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons
# to whom the Software is furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all copies or
# substantial portions of the Software.
"""BigQuery target class."""
import os
import copy
import time
import uuid
from typing import TYPE_CHECKING, Callable, Dict, List, Optional, Tuple, Type, Union

from singer_sdk import Sink
from singer_sdk import typing as th
from singer_sdk.target_base import Target

from target_bigquery.batch_job import BigQueryBatchJobDenormalizedSink, BigQueryBatchJobSink
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from target_bigquery.core import (
    BaseBigQuerySink,
    BaseWorker,
    BigQueryCredentials,
    ParType,
    bigquery_client_factory,
    transform_column_name,
)
from target_bigquery.gcs_stage import BigQueryGcsStagingDenormalizedSink, BigQueryGcsStagingSink
from target_bigquery.storage_write import (
    BigQueryStorageWriteDenormalizedSink,
    BigQueryStorageWriteSink,
)
from target_bigquery.streaming_insert import (
    BigQueryStreamingInsertDenormalizedSink,
    BigQueryStreamingInsertSink,
)

if TYPE_CHECKING:
    from multiprocessing import Process, Queue
    from multiprocessing.connection import Connection

# Defaults for target worker pool parameters
MAX_WORKERS = 15
"""Maximum number of workers to spawn."""
MAX_JOBS_QUEUED = 30
"""Maximum number of jobs placed in the global queue to avoid memory overload."""
WORKER_CAPACITY_FACTOR = 5
"""Jobs enqueued must exceed the number of active workers times this number."""
WORKER_CREATION_MIN_INTERVAL = 5
"""Minimum time between worker creation attempts."""
MAX_RESPAWNS_WITHOUT_PROGRESS = 25
"""PQ-3820 backstop: if the pool respawns this many workers while jobs are
pending and NOT a single job completes in between, the target is unreachable
(e.g. its table was deleted mid-sync) — stop respawning and abort instead of
looping forever."""


class TargetBigQuery(Target):
    """Target for BigQuery."""

    _MAX_RECORD_AGE_IN_MINUTES = 5.0
    
    name = "target-bigquery"
    config_jsonschema = th.PropertiesList(
        th.Property(
            "credentials_path",
            th.StringType,
            description="The path to a gcp credentials json file.",
        ),
        th.Property(
            "credentials_json",
            th.StringType,
            description="A JSON string of your service account JSON file.",
        ),
        th.Property(
            "project",
            th.StringType,
            description="The target GCP project to materialize data into.",
            required=True,
        ),
        th.Property(
            "dataset",
            th.StringType,
            description="The target dataset to materialize data into.",
            required=True,
        ),
        th.Property(
            "location",
            th.StringType,
            description="The target dataset/bucket location to materialize data into.",
            default="US",
        ),
        th.Property(
            "batch_size",
            th.IntegerType,
            description="The maximum number of rows to send in a single batch or commit.",
            default=500,
        ),
        th.Property(
            "fail_fast",
            th.BooleanType,
            description="Fail the entire load job if any row fails to insert.",
            default=True,
        ),
        th.Property(
            "timeout",
            th.IntegerType,
            description="Default timeout for batch_job and gcs_stage derived LoadJobs.",
            default=600,
        ),
        th.Property(
            "denormalized",
            th.BooleanType,
            description=(
                "Determines whether to denormalize the data before writing to BigQuery. A false"
                " value will write data using a fixed JSON column based schema, while a true value"
                " will write data using a dynamic schema derived from the tap."
            ),
            default=False,
        ),
        th.Property(
            "method",
            th.CustomType(
                {
                    "type": "string",
                    "enum": [
                        "storage_write_api",
                        "batch_job",
                        "gcs_stage",
                        "streaming_insert",
                    ],
                }
            ),
            description="The method to use for writing to BigQuery.",
            default="storage_write_api",
            required=True,
        ),
        th.Property(
            "generate_view",
            th.BooleanType,
            description=(
                "Determines whether to generate a view based on the SCHEMA message parsed from the"
                " tap. Only valid if denormalized=false meaning you are using the fixed JSON column"
                " based schema."
            ),
            default=False,
        ),
        th.Property(
            "bucket",
            th.StringType,
            description="The GCS bucket to use for staging data. Only used if method is gcs_stage.",
        ),
        th.Property(
            "partition_granularity",
            th.CustomType(
                {
                    "type": "string",
                    "enum": [
                        "year",
                        "month",
                        "day",
                        "hour",
                    ],
                }
            ),
            default="month",
            description="The granularity of the partitioning strategy. Defaults to month.",
        ),
        th.Property(
            "cluster_on_key_properties",
            th.BooleanType,
            default=False,
            description=(
                "Determines whether to cluster on the key properties from the tap. Defaults to"
                " false. When false, clustering will be based on _sdc_batched_at instead."
            ),
        ),
        th.Property(
            "column_name_transforms",
            th.ObjectType(
                th.Property(
                    "lower",
                    th.BooleanType,
                    default=False,
                    description="Lowercase column names",
                ),
                th.Property(
                    "quote",
                    th.BooleanType,
                    default=False,
                    description="Quote columns during DDL generation",
                ),
                th.Property(
                    "add_underscore_when_invalid",
                    th.BooleanType,
                    default=False,
                    description="Add an underscore when a column starts with a digit",
                ),
                th.Property(
                    "snake_case",
                    th.BooleanType,
                    default=False,
                    description="Convert columns to snake case",
                ),
            ),
            description=(
                "Accepts a JSON object of options with boolean values to enable them. The available"
                " options are `quote` (quote columns in DDL), `lower` (lowercase column names),"
                " `add_underscore_when_invalid` (add underscore if column starts with digit), and"
                " `snake_case` (convert to snake case naming). For fixed schema, this transform"
                " only applies to the generated view if enabled."
            ),
            required=False,
        ),
        th.Property(
            "table_name_prefix",
            th.StringType,
            description="A fixed prefix prepended to all table names (e.g. 'bronze_').",
            required=False,
        ),
        th.Property(
            "options",
            th.ObjectType(
                th.Property(
                    "storage_write_batch_mode",
                    th.BooleanType,
                    default=False,
                    description=(
                        "By default, we use the default stream (Committed mode) in the"
                        " storage_write_api load method which results in streaming records which"
                        " are immediately available and is generally fastest. If this is set to"
                        " true, we will use the application created streams (Committed mode) to"
                        " transactionally batch data on STATE messages and at end of pipe."
                    ),
                ),
                th.Property(
                    "process_pool",
                    th.BooleanType,
                    default=False,
                    description=(
                        "By default we use an autoscaling threadpool to write to BigQuery. If set"
                        " to true, we will use a process pool."
                    ),
                ),
                th.Property(
                    "max_workers",
                    th.IntegerType,
                    required=False,
                    description=(
                        "By default, each sink type has a preconfigured max worker pool limit."
                        " This sets an override for maximum number of workers in the pool."
                    ),
                ),
            ),
            description=(
                "Accepts a JSON object of options with boolean values to enable them. These are"
                " more advanced options that shouldn't need tweaking but are here for flexibility."
            ),
        ),
        th.Property(
            "upsert",
            th.CustomType(
                {
                    "anyOf": [
                        {"type": "boolean"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                }
            ),
            default=False,
            description=(
                "Determines if we should upsert. Defaults to false. A value of true will write to a"
                " temporary table and then merge into the target table (upsert). This requires the"
                " target table to be unique on the key properties. A value of false will write to"
                " the target table directly (append). A value of an array of strings will evaluate"
                " the strings in order using fnmatch. At the end of the array, the value of the"
                " last match will be used. If not matched, the default value is false (append)."
            ),
        ),
        th.Property(
            "overwrite",
            th.CustomType(
                {
                    "anyOf": [
                        {"type": "boolean"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                }
            ),
            default=False,
            description=(
                "Determines if the target table should be overwritten on load. Defaults to false. A"
                " value of true will write to a temporary table and then overwrite the target table"
                " inside a transaction (so it is safe). A value of false will write to the target"
                " table directly (append). A value of an array of strings will evaluate the strings"
                " in order using fnmatch. At the end of the array, the value of the last match will"
                " be used. If not matched, the default value is false. This is mutually exclusive"
                " with the `upsert` option. If both are set, `upsert` will take precedence."
            ),
        ),
        th.Property(
            "dedupe_before_upsert",
            th.CustomType(
                {
                    "anyOf": [
                        {"type": "boolean"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                }
            ),
            default=False,
            description=(
                "This option is only used if `upsert` is enabled for a stream. The selection"
                " criteria for the stream's candidacy is the same as upsert. If the stream is"
                " marked for deduping before upsert, we will create a _session scoped temporary"
                " table during the merge transaction to dedupe the ingested records. This is useful"
                " for streams that are not unique on the key properties during an ingest but are"
                " unique in the source system. Data lake ingestion is often a good example of this"
                " where the same unique record may exist in the lake at different points in time"
                " from different extracts."
            ),
        ),
        th.Property(
            "schema_resolver_version",
            th.IntegerType,
            default=2,
            description=(
                "The version of the schema resolver to use. Defaults to 2. Version 2 uses JSON as a"
                " fallback during denormalization. This only has an effect if denormalized=true"
            ),
            allowed_values=[1, 2],
        ),
        th.Property(
            "checkpoint_row_threshold",
            th.IntegerType,
            default=10_000,
            description=(
                "The number of records to process (across all streams) before triggering a mid-run"
                " checkpoint (MERGE staged rows into the target table and emit a STATE message) at"
                " the next category/stream boundary. Only applies to merge/upsert streams. A value"
                " of 0 checkpoints at every category boundary; a very large value effectively"
                " disables mid-run checkpoints (only end-of-pipe finalizes)."
            ),
        ),
        th.Property(
            "enable_execute_sql",
            th.BooleanType,
            default=False,
            description="Run EXECUTE_SQL messages meant for bigquery. Off: the run fails on one.",
        ),
    ).to_dict()

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.max_parallelism = 1
        # Buffer for DELETERECORD Singer messages keyed by stream name.
        # Populated in _process_unknown_message; applied before the stream's rows
        # reach the real table (drain_one for sinks without staging, drain_all
        # before staging is published), so deletes always land before inserts.
        self._delete_buffer: dict = {}
        (
            self.proc_cls,
            self.pipe_cls,
            self.queue_cls,
            self.par_typ,
        ) = self.get_parallelization_components()
        self.queue = self.queue_cls()
        self.job_notification, self.job_notifier = self.pipe_cls(False)
        self.log_notification, self.log_notifier = self.pipe_cls(False)
        self.error_notification, self.error_notifier = self.pipe_cls(False)
        self._credentials = BigQueryCredentials(
            self.config.get("credentials_path"),
            self.config.get("credentials_json"),
            self.config["project"],
        )

        def worker_factory():
            return self.get_sink_class().worker_cls_factory(
                self.proc_cls,
                self.config,
            )(
                ext_id=uuid.uuid4().hex,
                queue=self.queue,
                credentials=self._credentials,
                job_notifier=self.job_notifier,
                log_notifier=self.log_notifier,
                error_notifier=self.error_notifier,
            )

        self.worker_factory = worker_factory
        self.workers: List[Union[BaseWorker, "Process"]] = []
        self.worker_pings: Dict[str, float] = {}
        self._jobs_enqueued = 0
        self._last_worker_creation = 0.0
        # Mid-run checkpoint trigger (PQ-3547): count records across all
        # streams since the last checkpoint; a STATE message at or past the
        # threshold triggers a non-endofpipe drain_all() (MERGE + emit state).
        self._checkpoint_row_threshold = int(self.config.get("checkpoint_row_threshold", 10_000))
        self._records_since_checkpoint = 0
        self._last_schema_stream = None
        # Track an un-emitted STATE independently of the record counter. A
        # max-age drain_all() resets _records_since_checkpoint to 0 (emitting the
        # then-current state); if the tap then emits a table's final STATE with no
        # new records, the counter stays 0 and the stream-boundary check would
        # skip that final bookmark. This flag lets the boundary drain fire when a
        # STATE is pending even though no records have accrued (PQ-3547).
        self._state_pending = False
        # PQ-3820: counts worker respawns since the last completed job. Reset in
        # drain_one on every completion ping; tripped in resize_worker_pool.
        self._respawns_since_progress = 0

    def increment_jobs_enqueued(self) -> None:
        """Increment the number of jobs enqueued."""
        self._jobs_enqueued += 1

    # We can expand this to support other parallelization methods in the future.
    # We woulod approach this by adding a new ParType enum and interpreting the
    # the Process, Pipe, and Queue classes as protocols which can be duck-typed.

    def get_parallelization_components(
        self, default=ParType.THREAD
    ) -> Tuple[
        Type["Process"],
        Callable[[bool], Tuple["Connection", "Connection"]],
        Callable[[], "Queue"],
        ParType,
    ]:
        """Get the appropriate Process, Pipe, and Queue classes and the assoc ParTyp enum."""
        use_procs: Optional[bool] = self.config.get("options", {}).get("process_pool")

        if use_procs is None:
            use_procs = default == ParType.PROCESS

        if not use_procs:
            from multiprocessing.dummy import Pipe, Process, Queue

            self.logger.info("Using thread-based parallelism")
            return Process, Pipe, Queue, ParType.THREAD
        else:
            from multiprocessing import Pipe, Process, Queue

            self.logger.info("Using process-based parallelism")
            return Process, Pipe, Queue, ParType.PROCESS

    # Worker management methods, which are used to manage the number of
    # workers in the pool. The ensure_workers method should be called
    # periodically to ensure that the pool is at the correct size, ideally
    # once per batch.

    @property
    def add_worker_predicate(self) -> bool:
        """Predicate determining when it is valid to add a worker to the pool."""
        return (
            self._jobs_enqueued
            > getattr(self.get_sink_class(), "WORKER_CAPACITY_FACTOR", WORKER_CAPACITY_FACTOR)
            * (len(self.workers) + 1)
            and len(self.workers)
            < self.config.get("options", {}).get(
                "max_workers",
                getattr(self.get_sink_class(), "MAX_WORKERS", MAX_WORKERS),
            )
            and time.time() - self._last_worker_creation
            > getattr(
                self.get_sink_class(),
                "WORKER_CREATION_MIN_INTERVAL",
                WORKER_CREATION_MIN_INTERVAL,
            )
        )

    def resize_worker_pool(self) -> None:
        """Right-sizes the worker pool.

        Workers self terminate when they have been idle for a while.
        This method will remove terminated workers and add new workers
        if the add_worker_predicate evaluates to True. It will always
        ensure that there is at least one worker in the pool."""
        workers_to_cull = []
        worker_spawned = False
        for i, worker in enumerate(self.workers):
            if not worker.is_alive():
                workers_to_cull.append(i)
        for i in reversed(workers_to_cull):
            worker = self.workers.pop(i)
            worker.join()  # Wait for the worker to terminate. This should be a no-op.
            self.logger.info("Culling terminated worker %s", worker.ext_id)
        while self.add_worker_predicate or not self.workers:
            # PQ-3820 backstop: if we keep respawning while work is pending but
            # nothing ever completes, the target is unreachable (e.g. its table
            # was deleted mid-sync). Give up instead of looping forever.
            if self._respawns_since_progress >= MAX_RESPAWNS_WITHOUT_PROGRESS:
                raise RuntimeError(
                    f"target-bigquery: {self._respawns_since_progress} worker "
                    f"respawns with no successful append and jobs still pending — "
                    f"target appears permanently unavailable (e.g. table/dataset "
                    f"deleted). Aborting sync."
                )
            worker = self.worker_factory()
            worker.start()
            self.workers.append(worker)
            worker_spawned = True
            # Only count respawns that happen while work is pending; idle
            # respawns (worker self-terminated waiting for a slow tap) are not
            # failures and must not trip the backstop.
            if self._jobs_enqueued > 0:
                self._respawns_since_progress += 1
            self.logger.info("Adding worker %s", worker.ext_id)
            self._last_worker_creation = time.time()
        if worker_spawned:
            ...

    # SDK overrides to inject our worker management logic and sink selection.

    def get_sink_class(self, stream_name: Optional[str] = None) -> Type[BaseBigQuerySink]:
        """Returns the sink class to use for a given stream based on user config."""
        _ = stream_name
        method, denormalized = self.config.get("method", "storage_write_api"), self.config.get(
            "denormalized", False
        )
        if method == "batch_job":
            if denormalized:
                return BigQueryBatchJobDenormalizedSink
            return BigQueryBatchJobSink
        elif method == "streaming_insert":
            if denormalized:
                return BigQueryStreamingInsertDenormalizedSink
            return BigQueryStreamingInsertSink
        elif method == "gcs_stage":
            if denormalized:
                return BigQueryGcsStagingDenormalizedSink
            return BigQueryGcsStagingSink
        elif method == "storage_write_api":
            if denormalized:
                return BigQueryStorageWriteDenormalizedSink
            return BigQueryStorageWriteSink
        raise ValueError(f"Unknown method: {method}")

    def get_sink(
        self,
        stream_name: str,
        *,
        record: Optional[dict] = None,
        schema: Optional[dict] = None,
        key_properties: Optional[List[str]] = None,
    ) -> Sink:
        """Get a sink for a stream. If the sink does not exist, create it. This override skips sink recreation
        on schema change. Meaningful mid stream schema changes are not supported and extremely rare to begin
        with. Most taps provide a static schema at stream init. We handle +90% of cases with this override without
        the undue complexity or overhead of mid-stream schema evolution. If you need to support mid-stream schema
        evolution on a regular basis, you should be using the fixed schema load pattern."""
        _ = record
        if schema is None:
            self._assert_sink_exists(stream_name)
            return self._sinks_active[stream_name]
        existing_sink = self._sinks_active.get(stream_name, None)
        if not existing_sink:
            return self.add_sink(stream_name, schema, key_properties)
        return existing_sink

    # ------------------------------------------------------------------ #
    # delete-sync support                                                  #
    # ------------------------------------------------------------------ #

    supports_delete_sync: bool = True
    """Advertises delete-sync capability to baserow's target-support gate."""

    def _process_unknown_message(self, message_dict: dict) -> None:
        """Intercept DELETERECORD messages; delegate everything else to the SDK.

        DELETERECORD is a Peliqan Singer extension not in the SDK's
        SingerMessageType enum, so the SDK routes it here.  We buffer the
        record keyed by stream; _flush_deletes() applies it before the stream's
        rows reach the real table (drain_one / drain_all).
        """
        if message_dict.get("type") == "DELETERECORD":
            stream = message_dict.get("stream", "")
            record = message_dict.get("record", {})
            self._delete_buffer.setdefault(stream, []).append(record)
            return
        if message_dict.get("type") == "EXECUTE_SQL":
            self._execute_sql(message_dict)
            return
        super()._process_unknown_message(message_dict)

    def _execute_sql(self, message_dict: dict) -> None:
        """EXECUTE_SQL: {"type": "EXECUTE_SQL", "target": "bigquery" | [...], "sql": "..."}.

        Runs only when "bigquery" is `target` (or in it, case-insensitive) and the config
        sets enable_execute_sql. Needs method batch_job or storage_write_api and no
        active overwrite stream (config `overwrite`): only then does drain_all() MERGE every
        upsert stream into its table, so the SQL sees all rows sent before it. Otherwise
        the message is refused, because rows would still be in staging (or in GCS) and
        the STATE sent afterwards would cover rows that were never loaded. The STATE is
        held until the SQL finished; a failing job fails the run."""
        targets = message_dict.get("target")
        if isinstance(targets, str):
            targets = [targets]
        if not isinstance(targets, list) or not targets or not all(isinstance(t, str) for t in targets):
            raise ValueError("`target` is required in EXECUTE_SQL (a target type or a list)")
        if "bigquery" not in [t.strip().lower() for t in targets]:
            self.logger.warning("EXECUTE_SQL for %s skipped: not meant for bigquery", ", ".join(targets))
            return
        sql = message_dict.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("`sql` is required in EXECUTE_SQL")
        if not self.config.get("enable_execute_sql"):
            raise ValueError("EXECUTE_SQL refused: enable_execute_sql is not set in the target config")
        if not self._method_supports_checkpoint():
            raise ValueError(
                f"EXECUTE_SQL refused: method {self.config.get('method')} loads rows only at the end of"
                " the run; use batch_job or storage_write_api"
            )
        if any(getattr(sink, "overwrite_target", None) is not None for sink in self._sinks_active.values()):
            raise ValueError(
                "EXECUTE_SQL refused: an overwrite stream (config `overwrite`) is active in this run, so"
                " rows of the other streams cannot be merged before the SQL"
            )

        # Write everything received before the message, but hold its STATE back until
        # the SQL finished.
        self._hold_state, self._held_state = True, None
        try:
            self.drain_all(is_endofpipe=False)
        finally:
            self._hold_state = False
        client = bigquery_client_factory(self._credentials)
        # Unqualified table names resolve to the configured dataset
        job_config = bigquery.QueryJobConfig(
            default_dataset=f"{self.config['project']}.{self.config['dataset']}"
        )
        try:
            job = client.query(sql, job_config=job_config, location=self.config.get("location"))
            job.result()
        except Exception as ex:
            # The SQL itself is not logged: it can carry data. The error reason says what failed.
            reason = ((getattr(ex, "errors", None) or [{}])[0] or {}).get("reason")
            raise RuntimeError(
                f"EXECUTE_SQL failed ({len(sql)} chars): {type(ex).__name__}"
                + (f" (reason {reason})" if reason else "")
            ) from None
        rows = job.num_dml_affected_rows
        self.logger.info("EXECUTE_SQL done (%s%s chars)", f"{rows} row(s), " if rows is not None else "", len(sql))
        if self._held_state is not None:
            super()._write_state_message(self._held_state)
            self._held_state = None

    _hold_state = False
    _held_state = None

    def _write_state_message(self, state: dict) -> None:
        """While an EXECUTE_SQL drains (see _execute_sql), keep the STATE until its SQL ran."""
        if self._hold_state:
            self._held_state = state
            return
        super()._write_state_message(state)

    def _process_record_message(self, message_dict: dict) -> None:
        """Process a RECORD message, then tally it toward the checkpoint window."""
        super()._process_record_message(message_dict)
        self._records_since_checkpoint += 1

    def _process_activate_version_message(self, message_dict: dict) -> None:
        """Publish a versioned stream as soon as its ACTIVATE_VERSION arrives.

        The tap sends ACTIVATE_VERSION after the stream's last record, so every
        row for this version is either buffered in the sink or in flight in a
        worker. Drain the buffer, then run the same durability barrier as the
        mid-run checkpoint (join workers, surface worker errors, per-method
        pre_state_hook) before swapping, so no row lands after the swap. The
        worker pool re-grows on the next drain_one(). A failure raises before
        the swap, leaving the live table untouched."""
        super()._process_activate_version_message(message_dict)
        sink = self.get_sink(message_dict["stream"])
        if getattr(sink, "activate_version_target", None) is None:
            return
        self.drain_one(sink)
        self._shutdown_workers()
        self._raise_pending_worker_error()
        sink.pre_state_hook()
        sink.publish_version()

    def _method_supports_checkpoint(self) -> bool:
        """Whether the configured target method supports the non-destructive
        checkpoint()/MERGE path PQ-3547 relies on. Only `batch_job` and
        `storage_write_api` do; `gcs_stage` and `streaming_insert` keep their
        origin/master mid-run behavior. The default method is
        `storage_write_api`."""
        return self.config.get("method", "storage_write_api") in (
            "batch_job",
            "storage_write_api",
        )

    def _sink_checkpoint_eligible(self, sink: "BaseBigQuerySink") -> bool:
        """Whether an individual active sink may be checkpointed (MERGE) on a
        mid-run drain. Eligible only when the method supports checkpointing AND
        the sink is upserting (`merge_target is not None`) AND it is not an
        overwrite sink (`overwrite_target is None`). An overwrite sink DROPs +
        recreates the real table, and mid-run that would truncate/replace it
        before end-of-pipe -- not this feature's contract.

        Used per sink in drain_all()'s non-endofpipe branch: this is the gate
        that also covers the singer-sdk max-age drain, which calls
        drain_all(is_endofpipe=False) directly and bypasses the
        _process_state_message trigger below."""
        return (
            self._method_supports_checkpoint()
            and getattr(sink, "merge_target", None) is not None
            and getattr(sink, "overwrite_target", None) is None
        )

    def _row_threshold_checkpoint_eligible(self) -> bool:
        """Whether this run is in scope for PQ-3547 row-threshold mid-run
        checkpoints (MERGE + STATE at a category boundary).

        Requires the method to support checkpointing and at least one active
        sink to be actually upserting (`merge_target is not None`). If ANY
        active sink is in overwrite mode the whole run stays out of scope
        (origin/master behavior) -- §5.3 trigger condition "no active sink is
        in overwrite mode". The per-sink drain_all gate
        (_sink_checkpoint_eligible) is finer-grained; this run-level gate only
        decides whether the row-threshold trigger fires at all."""
        if not self._method_supports_checkpoint():
            return False
        sinks = list(self._sinks_active.values())
        if any(getattr(sink, "overwrite_target", None) is not None for sink in sinks):
            return False
        return any(getattr(sink, "merge_target", None) is not None for sink in sinks)

    def _process_state_message(self, message_dict: dict) -> None:
        """Process a STATE message (category/stream boundary), then checkpoint
        mid-run if enough records have accrued since the last checkpoint.

        threshold == 0 means every category boundary checkpoints (counter is
        always >= 0). A very large threshold effectively disables mid-run
        checkpoints (only max-age and end-of-pipe still finalize).
        """
        super()._process_state_message(message_dict)
        # A STATE arrived and may need emitting at the next boundary even if the
        # record counter is reset by a max-age drain before then (PQ-3547).
        self._state_pending = True
        if (
            self._checkpoint_row_threshold >= 0
            and self._records_since_checkpoint >= self._checkpoint_row_threshold
            and self._row_threshold_checkpoint_eligible()
        ):
            self.drain_all(is_endofpipe=False)

    def _process_schema_message(self, message_dict: dict) -> None:
        """Checkpoint the completed previous table at a genuine stream boundary.

        A SCHEMA for a DIFFERENT stream means the previous table is done. We
        checkpoint it here regardless of the row threshold, so even a small
        table (below checkpoint_row_threshold) gets its bookmark persisted per
        PQ-3547 "bookmark after each table". The threshold still coalesces
        checkpoints WITHIN a single long stream. A re-emitted/evolved schema for
        the SAME stream is not a boundary. Gated the same as the threshold
        trigger (eligible method + a merge sink + no overwrite sink) and only
        when there are un-checkpointed records OR a pending un-emitted STATE, so
        it is a no-op for out-of-scope methods and adds no empty drains.
        """
        stream = message_dict.get("stream")
        if (
            self._last_schema_stream is not None
            and stream != self._last_schema_stream
            and (self._records_since_checkpoint > 0 or self._state_pending)
            and self._row_threshold_checkpoint_eligible()
        ):
            self.drain_all(is_endofpipe=False)
        self._last_schema_stream = stream
        super()._process_schema_message(message_dict)

    def _shutdown_workers(self) -> None:
        """Tear down the worker PROCESSES only -- never touches sinks or state.

        This is the process-teardown half of the old drain_all(is_endofpipe=True)
        body, extracted so the error path in drain_one() can stop workers WITHOUT
        going through the sink clean_up() / checkpoint() / _flush_deletes() /
        _write_state_message() machinery. Emitting a STATE message after a worker
        reported a load failure would advance the bookmark past a failed batch and
        silently drop data (PQ-3547 P0).

        Uses a stable snapshot of self.workers and is safe on an empty list. This
        also fixes the old inline join loop
        (`while len(self.workers): worker.join(); worker = self.workers.pop()`),
        which double-joined the last worker and skipped the first."""
        workers = list(self.workers)
        for worker in workers:
            if worker.is_alive():
                self.queue.put(None)
        for worker in workers:
            worker.join()
        self.workers.clear()

    def _pump_backpressure(self) -> None:
        """Called from a sink's enqueue backpressure loop (process_batch) while
        the job queue is full. Unlike drain_one it does NOT drain sinks (which
        would re-enter process_batch), so it is re-entrancy safe. It respawns
        dead workers so a stalled queue can drain / the respawn budget can trip,
        and raises immediately on a reported worker error — so a permanently
        failing sync (e.g. its table was deleted) terminates instead of spinning
        in the backpressure loop forever (PQ-3820)."""
        self.resize_worker_pool()
        while self.job_notification.poll():
            ext_id = self.job_notification.recv()
            self.worker_pings[ext_id] = time.time()
            self._jobs_enqueued -= 1
            self._respawns_since_progress = 0
        if self.error_notification.poll() and self.config.get("fail_fast", True):
            e, msg = self.error_notification.recv()
            self.logger.error("Worker error during enqueue backpressure; terminating: %s" % msg)
            raise RuntimeError(msg) from e

    def drain_one(self, sink: Sink) -> None:  # type: ignore
        """Drain a sink. Includes a hook to manage the worker pool and notifications."""
        #self.logger.info(f"Jobs queued : {self.queue.qsize()} | Max nb jobs queued : {os.cpu_count() * 4} | Nb workers : {len(self.workers)} | Max nb workers : {os.cpu_count() * 2}")
        # Deletes before inserts (PQ-4461): apply this stream's buffered deletes before
        # its batch is written.
        if sink.current_size and sink.stream_name in self._delete_buffer:
            self._flush_deletes(sink.stream_name)
        while self.job_notification.poll():
            ext_id = self.job_notification.recv()
            self.worker_pings[ext_id] = time.time()
            self._jobs_enqueued -= 1
            self._respawns_since_progress = 0  # a completed job = progress (PQ-3820)
        while self.log_notification.poll():
            msg = self.log_notification.recv()
            self.logger.info(msg)
        if self.error_notification.poll():
            e, msg = self.error_notification.recv()
            if self.config.get("fail_fast", True):
                self.logger.error(msg)
                # Tear down worker PROCESSES only and re-raise. We must NOT call
                # drain_all() here: that path runs sink.clean_up()/checkpoint(),
                # _flush_deletes() and _write_state_message(), which would emit a
                # STATE message advancing the bookmark past the failed batch and
                # silently drop data on resume (PQ-3547 P0). Preserve the original
                # error even if teardown itself fails -- no fallback may emit STATE.
                try:
                    self._shutdown_workers()
                except Exception:
                    self.logger.error("Worker shutdown after error failed.")
                raise RuntimeError(msg) from e
        # Lazy staging generation (PQ-3547): a merge sink whose generation was
        # closed by a previous checkpoint gets a fresh staging table here,
        # immediately before its buffered records are turned into jobs. Gated
        # on current_size so empty drains never create a table.
        if sink.current_size:
            sink.ensure_staging()
        # Size the pool right before the batch is queued: the DELETE and the staging
        # table creation above can outlast an idle worker (they exit after 30 s), which
        # would leave the batch queued with no live worker.
        self.resize_worker_pool()
        super().drain_one(sink)

    def drain_all(self, is_endofpipe: bool = False) -> None:  # type: ignore
        """Drain all sinks and write state message. If is_endofpipe, execute clean_up() on all sinks.

        Fail-fast checkpoint finalization (PQ-3547): sinks are finalized
        (checkpoint() mid-run / clean_up() at end-of-pipe) in a plain loop
        with no per-sink exception handling. The first failure propagates
        immediately, before
        `_write_state_message()` run, so a failed checkpoint/clean_up emits
        no STATE for that boundary and the process exits non-zero. Earlier
        sinks that already finalized successfully in the same loop are not
        rolled back -- their data is durable and safe to replay (upsert +
        dedupe), but no new STATE reflects them until a later run succeeds.
        """
        state = copy.deepcopy(self._latest_state)
        sink: BaseBigQuerySink
        self._drain_all(list(self._sinks_active.values()), self.max_parallelism)
        # Tear down worker processes via the shared helper
        # (fixes the old double-join/skip-first bug), which enqueues a None
        # sentinel per alive worker so each exits its blocking
        # queue.get(timeout=30.0) immediately -- a bare join() here would block
        # ~30s per worker until that Empty timeout elapsed, wasting tens of
        # minutes over a data-heavy stream that checkpoints often (PQ-3547). It
        # also clears self.workers, so resize_worker_pool() in drain_one()
        # re-grows the pool on the next records.
        self._shutdown_workers()
        self._raise_pending_worker_error()
        # Deletes before inserts (PQ-4461): remaining DELETERECORDs before staging is
        # published below; a failure raises before publish and STATE.
        if self._delete_buffer:
            self._flush_deletes()
        if is_endofpipe:
            for sink in self._sinks_active.values():
                sink.clean_up()
        else:
            # Mid-run drain (row-threshold / max-age checkpoint).
            # Run-level overwrite exclusion (PQ-3547 §5.3/§10, P2). This branch
            # also runs on the singer-sdk max-age timer (_handle_max_record_age
            # -> drain_all(is_endofpipe=False)), which bypasses the
            # _process_state_message trigger. The rule is run-level: if ANY active
            # sink is in overwrite mode, NO sink is checkpointed on the mid-run
            # drain -- every sink keeps its origin/master pre_state_hook()
            # behavior. Per-sink gating alone would wrongly MERGE an upsert sink
            # that coexists with an overwrite sink. With no overwrite target
            # present, fall back to the finer-grained per-sink eligibility gate so
            # out-of-scope sinks (gcs_stage/streaming_insert) still use
            # pre_state_hook(). Fail-fast: no try/except -- the first checkpoint()
            # error propagates before the counter reset and STATE.
            has_overwrite = any(
                getattr(sink, "overwrite_target", None) is not None
                for sink in self._sinks_active.values()
            )
            for sink in self._sinks_active.values():
                if not has_overwrite and self._sink_checkpoint_eligible(sink):
                    sink.checkpoint()
                else:
                    sink.pre_state_hook()
            self._records_since_checkpoint = 0
        if state:
            self._write_state_message(state)
            # The pending STATE has now been emitted; clear the flag so a later
            # stream boundary does not force a redundant empty drain (PQ-3547).
            self._state_pending = False
        self._reset_max_record_age()

    def _raise_pending_worker_error(self) -> None:
        """Surface worker errors that arrived after the last drain_one poll.

        Workers report failures (e.g. a record too large for any AppendRows
        request, or a job that exhausted its retries) via the error notifier,
        which is normally polled in drain_one. Errors raised on the final jobs
        land after that last poll — without this check the target would exit 0
        and write a state message while rows were silently dropped."""
        if self.error_notification.poll() and self.config.get("fail_fast", True):
            e, msg = self.error_notification.recv()
            self.logger.error(msg)
            raise RuntimeError(msg) from e
    def _flush_deletes(self, stream_name: Optional[str] = None) -> None:
        """Apply buffered DELETERECORDs as one batched, parameterized DELETE per
        table. Storage-mode-aware (FIXED -> JSON_VALUE(data,...), DENORMALIZED ->
        real columns). `stream_name` limits it to that stream's deletes; default
        is all streams.

        Error policy mirrors target-postgres: a delete that cannot be *applied* is
        a best-effort skip -- a key matching no rows is not an error in BigQuery
        (0 rows affected, no exception), and a missing table/dataset (NotFound,
        e.g. a stream never synced) is logged and skipped. Any other failure
        (connection, credentials, permission, quota, bad SQL) is raised so the
        caller does not advance the bookmark past deletes that never landed."""
        client = bigquery_client_factory(self._credentials)
        denormalized = self.config.get("denormalized", False)
        project, dataset = self.config["project"], self.config["dataset"]
        prefix = self.config.get("table_name_prefix", "")
        transforms = self.config.get("column_name_transforms", {})

        def accessor(col: str) -> str:
            # Compare as text: JSON_VALUE returns STRING; CAST aligns typed columns
            # with the str()-rendered parameter values.
            if denormalized:
                # Denormalized writes store columns under the transformed name
                # (core.SchemaTranslator.translate_record); apply the same
                # transform so the delete predicate targets the real column.
                physical = transform_column_name(col, **{**transforms, "quote": False})
                return f"CAST(`{physical}` AS STRING)"
            return f"JSON_VALUE(data, '$.{col}')"

        # Reuse the write-path batch size (baserow -> 5000, default fallback
        # 10_000). The values ride in a query parameter so query length is not the
        # limit, but chunking keeps each request well under BigQuery's 10 MB cap
        # and emits one DELETE per chunk (DML-quota friendly).
        batch_size = self.config.get("batch_size", 10_000)

        for stream, records in self._delete_buffer.items():
            if stream_name and stream != stream_name:
                continue
            if not records:
                continue
            name = prefix + stream.lower().replace("-", "_").replace(".", "_")
            escaped = f"`{project}`.`{dataset}`.`{name}`"
            cols = list(records[0].keys())  # stable column order across the batch

            if len(cols) == 1:
                key_expr = accessor(cols[0])
                vals = [str(r[cols[0]]) for r in records]
            else:
                # Composite key: join per-column text with the unit-separator
                # control char (assumed absent from GUID/int/text key values).
                key_expr = "CONCAT(" + ", '\\u001f', ".join(accessor(c) for c in cols) + ")"
                vals = ["\u001f".join(str(r[c]) for c in cols) for r in records]

            sql = f"DELETE FROM {escaped} WHERE {key_expr} IN UNNEST(@vals)"
            try:
                deleted = 0
                for start in range(0, len(vals), batch_size):
                    chunk = vals[start:start + batch_size]
                    job_config = bigquery.QueryJobConfig(
                        query_parameters=[
                            bigquery.ArrayQueryParameter("vals", "STRING", chunk)
                        ]
                    )
                    job = client.query(sql, job_config=job_config)
                    affected = job.result().num_dml_affected_rows
                    deleted = None if affected is None or deleted is None else deleted + affected
                self.logger.info(
                    "delete_records: deleted %s row(s) from %s (%d delete(s) requested)",
                    "an unknown number of" if deleted is None else deleted, name, len(vals),
                )
            except NotFound:
                # Table/dataset absent (e.g. a stream that was never synced). The
                # delete cannot apply; skip best-effort and continue other streams.
                self.logger.warning(
                    "delete-sync: table %s not found; skipping its deletes", name
                )
                continue
            # Any other exception (connection, credentials, permission, quota, bad
            # SQL) propagates: drain_all aborts before writing state, so the
            # bookmark is not advanced and the tap replays these deletes next run.

        if stream_name:
            self._delete_buffer.pop(stream_name, None)
        else:
            self._delete_buffer.clear()
