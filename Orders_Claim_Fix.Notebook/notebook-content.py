# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "82eb6182-32a8-4f32-b4ab-a6ab52f64205",
# META       "default_lakehouse_name": "LH_DQ_Test",
# META       "default_lakehouse_workspace_id": "a2466bf0-5886-4f77-bc9f-c305c6b3527c",
# META       "known_lakehouses": [
# META         {
# META           "id": "82eb6182-32a8-4f32-b4ab-a6ab52f64205"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "3f588a4c-2688-bd52-4801-2fde9ce5eecf",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Orders • Incremental processing
# 
# **First retry for Order202611230105HM.xlsx**  
# The parameters below are pinned to this file and start in read-only PREVIEW. Leave the original notebook idle. Its session can stay open. Run this notebook with the same Lakehouse and environment. The final cell checks the manifest, ledger and Bronze before planning the retry. Existing matching event quarantine records are allowed.
# 
# Wait for `READY_TO_RETRY` and confirm four applied, three held and two quarantined events. Only then change MODE to RUN and execute once. A different state stops the retry. Never clear a claim manually. After a successful run, use PREVIEW and clear EXPECTED_BATCH_ID to inspect the next file.
# 
# Start with **PREVIEW** in a new Fabric notebook session attached to the Orders Lakehouse and the environment containing the tested writers. Run all cells in order. The notebook uses the completed baseline and the existing Bronze table. It never replays the baseline or backfills its event ledger.
# 
# | Mode | What happens |
# |---|---|
# | **PREVIEW** | Read-only. Check discovery and plan the earliest registered file. If new files need registration, the result is `REGISTRATION_NEEDED`. |
# | **DISCOVER** | Register new files in the manifest and advance the discovery checkpoint. Return to PREVIEW to inspect the first file. |
# | **RUN** | Register new files and process at most one file in extraction order. On first publication, create `silver_orders` if there are eligible rows. |
# | **RESUME** | Recover a named interrupted run from this notebook. See the recovery instructions below. |
# 
# For later files, copy the new preview’s batch ID into `EXPECTED_BATCH_ID` before using RUN. An empty ID in RUN lets the notebook pick the next file. Keep only one Orders job active at a time. Return the mode to PREVIEW before saving a notebook for interactive use.
# 
# If an upstream decision is `fail_batch`, pass `BATCH_PUBLISH_BLOCKED = True`. This stops RUN and RESUME before any writes. PREVIEW can still show the blocked plan.


# PARAMETERS CELL ********************

MODE = "RUN"  # PREVIEW, DISCOVER, RUN or RESUME
EXPECTED_BATCH_ID = "82d4499c4549dd1b4c05ec255bb85b8c52953626efed349ebcad3538785f7da7"  # Optional for RUN. Required for RESUME.
CONFIRM_PRIOR_RUN_STOPPED = False
BATCH_PUBLISH_BLOCKED = False  # Pass True for an upstream fail_batch decision.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1 · Load the existing configuration
# 
# Use the default Lakehouse and its `Files/data_quality` directory. The notebook reads the Orders contract and the schema, event quality and current-state GX suites. It requires the existing manifest, checkpoint, event ledger, quarantine and Bronze tables. No manual DataFrames or cells from the earlier test notebook are needed.

# CELL ********************

from contextlib import ExitStack
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import great_expectations as gx
from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F
from fabric_dq import processing as p

ROOT = Path("/lakehouse/default/Files/data_quality")
SOURCE = "orders"
BRONZE = "bronze_orders_current"
SILVER = "silver_orders"
LEDGER = "dq_event_ledger"
MANIFEST = "dq_batch_manifest"
QUARANTINE = "dq_quarantine"


def require(ok, message):
    if not ok:
        raise p.ProcessingError(message)


def load_setup():
    package = version("fabric_dq")
    print("fabric_dq", package, p.__file__, "GX", gx.__version__)
    required = (
        "discover_and_register_batches",
        "claim_batch",
        "complete_batch",
        "build_event_quarantine_records",
        "build_lifecycle_quarantine_records",
        "write_quarantine_records",
        "build_event_ledger_actions",
        "persist_event_ledger_actions",
        "persist_incremental_bronze",
        "finalize_event_ledger_batch",
        "persist_silver_publication",
    )
    missing = [name for name in required if not callable(getattr(p, name, None))]
    require(not missing, f"Use the wheel containing the latest writers. Missing {missing}")
    require(
        "/data_quality/dev/" not in str(p.__file__).replace("\\", "/"),
        "Remove the development override.",
    )
    for name in (SOURCE, BRONZE, LEDGER, QUARANTINE, MANIFEST, "dq_processing_checkpoint"):
        require(spark.catalog.tableExists(name), f"Check the attached Lakehouse. Missing {name}")
    require(
        not spark.table(BRONZE).isEmpty(), "This notebook needs the existing baseline in Bronze."
    )
    fingerprint = sha256(package.encode())

    def read_config(relative):
        content = (ROOT / relative).read_bytes()
        fingerprint.update(sha256(content).digest())
        return json.loads(content.decode("utf-8-sig"))

    contract = read_config("contracts/orders_contract.json")
    if contract.get("silver", {}).get("warning_only_records_can_be_published") is True:
        print(
            "The contract still allows warnings in Silver. This pipeline follows the stricter policy and excludes them."
        )
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="orders_spark")
    asset = source.add_dataframe_asset(name="orders_dataframe")
    asset.add_batch_definition_whole_dataframe("orders_whole_dataframe")
    suites = {}
    for key in ("schema", "event_quality", "current_state"):
        name = f"orders_{key}_suite"
        spec = read_config(f"expectations/{name}.json")
        require(
            spec.get("name") == name and spec.get("expectations"),
            f"Missing or invalid suite {name}",
        )
        suites[key] = gx.ExpectationSuite(**spec)
    return contract, context, suites, fingerprint.hexdigest()


def latest(name):
    return DeltaTable.forName(spark, name).history(1).first()["version"]


def snapshot(name, number):
    return spark.read.format("delta").option("versionAsOf", number).table(name)


def cache_frame(stack, df):
    result = df.persist()
    stack.callback(result.unpersist)
    return result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2 · Validate one source file
# 
# GX checks the raw schema and incoming events. Identical event replays collapse to one row. Conflicting payloads or unresolved input failures stop processing before a fresh claim. A stopped file stays at the front of the queue for review. Discovery may already have registered it.

# CELL ********************

def failed_rules(result):
    rules = result["results"]
    require(
        rules and not any(r.get("exception_occurred") for r in rules),
        "GX could not evaluate all rules.",
    )
    failures = [r for r in rules if r.get("success") is not True]
    require((result.get("success") is True) == (not failures), "Inconsistent GX result.")
    for r in failures:
        require(r.get("rule_id"), "Failed GX rule without an identifier.")
        require(str(r.get("action", "")).lower() != "fail_batch", "GX requested a batch stop.")
    return {r["rule_id"] for r in failures}


def read_events(stack, row, source_version, contract, context, suites):
    raw = snapshot(SOURCE, source_version).where(F.col("SOURCE_FILE_PATH") == row.SOURCE_FILE_PATH)
    require(not raw.isEmpty(), "The manifest file is empty or missing.")
    checks = p.evaluate_incoming_batch(
        context, raw, schema_suite=suites["schema"], event_suite=suites["event_quality"]
    )
    schema_errors = failed_rules(checks["schema"])
    require(not schema_errors, f"Schema validation stopped processing. Review {schema_errors}")
    errors = failed_rules(checks["events"])
    require(
        not errors - {"EVT005"},
        f"Incoming GX checks need review before processing. Failed rules {errors}",
    )
    events = cache_frame(
        stack, p.add_event_identity(raw, row.BATCH_ID, "Surrogate key", contract["events"])
    )
    duplicates = {
        r[0]
        for r in p.classify_duplicate_events(events).select("DUPLICATE_TYPE").distinct().collect()
    }
    require(
        not duplicates - {"DUPLICATE_SAME_PAYLOAD"},
        "Hold this batch. One event has conflicting payloads.",
    )
    if duplicates:
        ordering = Window.partitionBy("EVENT_ID").orderBy("COPY_EXTRACTED_AT", "COPY_JOB_RUN_ID")
        events = cache_frame(
            stack, events.withColumn("_n", F.row_number().over(ordering)).where("_n=1").drop("_n")
        )
        checks = p.evaluate_batch_suite(
            context,
            events.select(*raw.columns),
            suites["event_quality"],
            result_format="COMPLETE",
            unexpected_index_column_names=["Surrogate key", "SOURCE_FILE_PATH"],
        )
        errors = failed_rules(checks)
    require(not errors, f"Review event uniqueness before processing. Failed rules {errors}")
    ledger = spark.table(LEDGER)
    history = p.classify_event_history(events, ledger)
    outcomes = {r[0] for r in history.select("EVENT_HISTORY_DECISION").distinct().collect()}
    allowed = {"NEW_EVENT"}
    if MODE == "RESUME":
        allowed.update(["RESUME_PENDING", "EXACT_REPLAY", "ALREADY_QUARANTINED", "REMAINS_HELD"])
    require(
        outcomes and outcomes <= allowed, f"Review event history before writing. Found {outcomes}"
    )
    # Rebuild a retry against the saved pre-claim snapshot. Staging checks every
    # original hash, key, reason and status before any destination merge.
    saved = ledger.where((F.col("SOURCE_TABLE") == SOURCE) & (F.col("BATCH_ID") == row.BATCH_ID))
    count = events.count()
    stored = saved.count()
    require(
        stored == 0
        or (
            MODE == "RESUME"
            and stored == count
            and saved.join(events, ["EVENT_ID", "PAYLOAD_HASH"], "left_anti").isEmpty()
        ),
        "Saved event identities or payloads disagree with this file.",
    )
    return events, count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3 · Check the restored snapshot before Silver
# 
# A rejected update can restore a previous version with a warning. Recheck the accepted snapshot after rejections so that warnings stay in Bronze and previously published warning rows are withdrawn. The original decisions still determine event outcomes.

# CELL ********************

# Read-only Fabric notebook cell. Define once before processing batches.
# Run this planning step before staging the ledger or changing Bronze.
# Keep the original acceptance policy for the ledger and quarantine.


def prepare_silver_plan(
    split,
    existing_silver_df,
    acceptance_policy,
    batch_id,
    *,
    context,
    current_state_suite,
    batch_publish_blocked,
):
    """Use the accepted snapshot for Silver eligibility after candidate rejection."""
    from fabric_dq import processing as p

    accepted = split["accepted_candidate_df"]
    silver_policy = acceptance_policy
    if not isinstance(batch_publish_blocked, bool):
        raise ValueError("batch_publish_blocked must be a boolean.")

    # Restoring a previous version or dropping an insert can change both
    # row-level warnings and uniqueness results for other orders.
    if split["rejected_keys"] and not batch_publish_blocked:
        checks = p.evaluate_batch_suite(
            context,
            accepted,
            current_state_suite,
            result_format="COMPLETE",
            unexpected_index_column_names=["SURROGATE_KEY"],
            return_unexpected_index_query=True,
        )
        failed = failed_rules(checks)
        analysis = p.analyze_candidate_validation(accepted, checks, batch_id)
        details = analysis["failure_summary"]["record_failures"]
        covered = {
            rule for detail in details.values() for rules in detail.values() for rule in rules
        }
        if failed != covered:
            raise p.ProcessingError("Cannot reconcile GX failures on the accepted snapshot.")
        silver_policy = p.build_candidate_acceptance_policy(analysis)
        if any(
            decision["disposition"] == "QUARANTINE_EVENT"
            for decision in silver_policy["incoming_event_decisions"].values()
        ):
            raise p.ProcessingError(
                "An incoming event still fails a critical check after acceptance. "
                "Stop before writing and reconcile the changed decisions."
            )

    return p.build_silver_publication_plan(
        accepted,
        existing_silver_df,
        silver_policy,
        batch_publish_blocked=batch_publish_blocked,
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4 · Prepare the event and publication plans
# 
# The ledger counts unique incoming events. Bronze and Silver counts describe snapshots and can include unchanged orders. A Silver upsert candidate may already match its destination. Quarantine counts include matching records from earlier attempts. The insert-only writer preserves their timestamps and resolution history.
# 
# For `Order202611230105HM.xlsx` the Fabric preview showed four passing inserts and three held updates. Keys `0006`, `0007` and `0008` had no existing Bronze row. Keys `0010` and `0011` failed `CST002`. The accepted snapshot and Silver upsert plan each contained nine rows, with zero withdrawals.

# CELL ********************

def make_plan(stack, row, versions, contract, context, suites):
    batch = row.BATCH_ID
    before = snapshot(BRONZE, versions["bronze"])
    require(
        before.where(F.col("LAST_EVENT_BATCH_ID") == batch).isEmpty(),
        "The starting snapshot already contains this file. Reconcile its manifest first.",
    )
    events, total = read_events(stack, row, versions["source"], contract, context, suites)
    ordered = p.classify_event_order(events, before)
    classified = cache_frame(
        stack, p.assign_event_dispositions(p.classify_event_lifecycle(ordered))
    )
    evaluation = p.evaluate_candidate_current_state(
        before, classified, context, suites["current_state"]
    )
    candidate = cache_frame(stack, evaluation["candidate_current_state_df"])
    checks = evaluation["candidate_validation"]
    failed = failed_rules(checks)
    analysis = p.analyze_candidate_validation(candidate, checks, batch)
    traced = analysis["failure_summary"]["record_failures"]
    covered = {rule for detail in traced.values() for rules in detail.values() for rule in rules}
    require(covered == failed, "Some GX failures have no record-level decision.")
    policy = p.build_candidate_acceptance_policy(analysis)
    split = p.filter_candidate_for_acceptance(before, candidate, policy)
    accepted = cache_frame(stack, split["accepted_candidate_df"])
    actions = cache_frame(
        stack, p.build_event_ledger_actions(classified, policy, source_table=SOURCE)
    )
    require(actions.count() == total, "Expected one ledger decision per unique event.")

    gx_rows = p.build_event_quarantine_records(
        split["rejected_candidate_df"],
        analysis,
        source_table=SOURCE,
        batch_id=batch,
        validation_results=checks,
    )
    lifecycle = p.build_lifecycle_quarantine_records(
        events, actions, source_table=SOURCE, batch_id=batch
    )
    quarantine = cache_frame(stack, gx_rows.unionByName(lifecycle))
    p.validate_quarantine_records(quarantine)
    require(
        dict(quarantine.dtypes) == dict(spark.table(QUARANTINE).dtypes),
        "Review the quarantine schema.",
    )
    existing = spark.table(QUARANTINE).where(
        (F.col("SOURCE_TABLE") == SOURCE) & (F.col("BATCH_ID") == batch)
    )
    require(
        existing.join(
            quarantine, ["QUARANTINE_KEY", "EVENT_ID", "SOURCE_RECORD_ID"], "left_anti"
        ).isEmpty(),
        "Stored quarantine rows disagree with this plan. Review the existing entries.",
    )
    q_count = quarantine.count()
    require(
        q_count == actions.where("EVENT_STATUS='QUARANTINED'").count(),
        "Quarantine decisions disagree.",
    )
    silver_before = (
        snapshot(SILVER, versions["silver"])
        if versions["silver"] is not None
        else accepted.limit(0)
    )
    silver = prepare_silver_plan(
        split,
        silver_before,
        policy,
        batch,
        context=context,
        current_state_suite=suites["current_state"],
        batch_publish_blocked=BATCH_PUBLISH_BLOCKED,
    )
    summary = dict(
        batch_id=batch,
        file=row.SOURCE_FILE_PATH,
        unique_events=total,
        bronze_snapshot_rows=accepted.count(),
        quarantine_events=q_count,
        silver_upsert_candidates=silver["silver_upsert_df"].count(),
        silver_withdrawals=silver["silver_withdrawal_keys_df"].count(),
        publication_blocked=silver["batch_blocked"],
    )
    print(json.dumps(summary, indent=2))
    actions.groupBy("EVENT_STATUS", "STATUS_REASON").count().orderBy(
        "EVENT_STATUS", "STATUS_REASON"
    ).show(truncate=False)
    if q_count:
        quarantine.select("SOURCE_RECORD_ID", "FAILED_RULE_IDS", "QUARANTINE_REASON").orderBy(
            "SOURCE_RECORD_ID"
        ).show(20, truncate=False)
    if MODE == "PREVIEW":
        actions.select("SURROGATE_KEY", "EVENT_STATUS", "STATUS_REASON").orderBy(
            "SURROGATE_KEY"
        ).show(20, truncate=False)
    return summary, actions, quarantine, accepted, silver

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5 · Commit and recover
# 
# After a successful claim, the notebook saves a small JSON file under `Files/data_quality/run_receipts/orders/` with the claim, Delta versions and a fingerprint of the package version and rule files. It contains the source path and no order payloads. Keep these files and the original Delta history available for recovery.
# 
# Each destination commits separately. The notebook stages the ledger, writes quarantine, merges Bronze, finalizes the ledger, publishes Silver and then completes the manifest. An interruption can leave a batch in `PROCESSING` even when some writes succeeded.
# 
# **To resume an interrupted write**
# 
# 1. Confirm the original run has stopped and no other Orders writer is active. Use PREVIEW to see the active batch ID.
# 2. Set `EXPECTED_BATCH_ID` to that ID, `CONFIRM_PRIOR_RUN_STOPPED = True` and `MODE = "RESUME"`. Run all cells.
# 3. Recovery uses the original source and Bronze versions, compares prior ledger decisions and rebuilds the plan against current Silver. If a receipt or Delta version is missing, or the rules or stored evidence conflict, stop and reconcile the batch. Do not reset the manifest or delete the ledger.
# 4. After completion, reset the parameters to the defaults. A completed file is excluded from subsequent runs.


# MARKDOWN ********************

# ### Manifest claim for fabric_dq 0.1.2
# 
# The original SQL update failed to bind its input parameters. This version passes text values as UTF-8 hex literals while retaining the conditional update and the check that exactly one row changed. It is local to this notebook. Other wheel versions use their packaged claim function.

# CELL ********************

from typing import Any
from fabric_dq.processing import _manifest_record, ProcessingError


def claim_batch(
    spark: Any,
    batch_id: str,
    *,
    source_table: str,
    manifest_table_name: str = "dq_batch_manifest",
) -> dict | None:
    """
    Claim the earliest discovered batch for this source in extraction order.

    Save the returned dictionary for complete_batch(). None means no claim
    was acquired. Never process a batch on that result or take over a live run.
    """
    try:
        table, _, row = _manifest_record(spark, manifest_table_name, source_table, batch_id)
        if row.STATUS != "DISCOVERED":
            return None

        # A processing batch blocks later files even though get_pending_batches()
        # lists only DISCOVERED rows. Keep ordering consistent with that reader.
        status = F.col("STATUS")
        first = (
            table.toDF()
            .filter(
                (F.col("SOURCE_TABLE") == source_table) & ~status.eqNullSafe("COMPLETED")
            )
            .orderBy(
                F.when(status == "DISCOVERED", 1).otherwise(0),
                "REC_RETRIEV_DATE",
                "BATCH_ID",
            )
            .select("BATCH_ID", "STATUS", "REC_RETRIEV_DATE")
            .first()
        )
        if first is None or first.BATCH_ID != batch_id or first.STATUS != "DISCOVERED":
            raise ProcessingError("Another batch is active or precedes this one.")
        if first.REC_RETRIEV_DATE is None:
            raise ProcessingError("Missing extraction timestamp in the manifest.")

        # Use the affected-row count from this UPDATE. Another run's
        # PROCESSING status alone is never evidence that this caller won.
        name = ".".join(
            "`" + part.replace("`", "``") + "`" for part in manifest_table_name.split(".")
        )
        # Pass plain SQL to the Delta UPDATE. Encode values as UTF-8 bytes so
        # only hex digits enter the SQL literal, even for quoted file names.
        def sql_text(value: str) -> str:
            return f"CAST(X'{value.encode('utf-8').hex()}' AS STRING)"

        result = spark.sql(
            f"""
            UPDATE {name}
               SET STATUS = 'PROCESSING', STARTED_AT = current_timestamp()
             WHERE SOURCE_TABLE = {sql_text(source_table)}
               AND BATCH_ID = {sql_text(batch_id)}
               AND SOURCE_FILE_PATH = {sql_text(row.SOURCE_FILE_PATH)}
               AND STATUS = 'DISCOVERED'
               AND STARTED_AT IS NULL AND COMPLETED_AT IS NULL
               AND BATCH_OUTCOME IS NULL AND ERROR_MESSAGE IS NULL
            """
        ).collect()
        if len(result) != 1 or len(result[0]) != 1 or result[0][0] not in (0, 1):
            raise ProcessingError("Could not verify the number of claimed rows.")
        if result[0][0] == 0:
            return None

        _, _, saved = _manifest_record(spark, manifest_table_name, source_table, batch_id)
        if saved.STATUS != "PROCESSING" or saved.SOURCE_FILE_PATH != row.SOURCE_FILE_PATH:
            raise ProcessingError("Batch claim verification failed.")
        return {
            "manifest_table_name": manifest_table_name,
            "source_table": source_table,
            "batch_id": batch_id,
            "source_file_path": saved.SOURCE_FILE_PATH,
            "started_at_us": saved.started_us,
        }
    except (ValueError, ProcessingError):
        raise
    except Exception as exc:
        raise ProcessingError(
            f"Could not confirm claim for {batch_id}. Check the manifest before retrying."
        ) from exc

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def current_versions():
    return dict(
        source=latest(SOURCE),
        bronze=latest(BRONZE),
        silver=latest(SILVER) if spark.catalog.tableExists(SILVER) else None,
    )


def read_claim(row):
    saved = (
        spark.table(MANIFEST)
        .where((F.col("SOURCE_TABLE") == SOURCE) & (F.col("BATCH_ID") == row.BATCH_ID))
        .select("STATUS", "SOURCE_FILE_PATH", F.expr("unix_micros(STARTED_AT)").alias("started"))
        .take(2)
    )
    require(
        len(saved) == 1
        and saved[0].STATUS == "PROCESSING"
        and saved[0].started is not None
        and saved[0].SOURCE_FILE_PATH == row.SOURCE_FILE_PATH,
        "The active claim has changed.",
    )
    return dict(
        manifest_table_name=MANIFEST,
        source_table=SOURCE,
        batch_id=row.BATCH_ID,
        source_file_path=row.SOURCE_FILE_PATH,
        started_at_us=saved[0].started,
    )


def receipt_path(claim):
    return ROOT / "run_receipts" / SOURCE / f"{claim['batch_id']}_{claim['started_at_us']}.json"


def restore(row, fingerprint):
    claim = read_claim(row)
    path = receipt_path(claim)
    require(
        path.is_file(),
        "No saved snapshot versions for this claim. Reconcile the manifest and ledger before continuing.",
    )
    saved = json.loads(path.read_text(encoding="utf-8"))
    require(
        saved["claim"] == claim and saved["config"] == fingerprint,
        "Claim, wheel version or rules changed. Review the saved run before recovery.",
    )
    return claim, saved["versions"]


def same_snapshot(left, right):
    right = right.select(*left.columns)
    return left.exceptAll(right).isEmpty() and right.exceptAll(left).isEmpty()


def commit_plan(row, versions, fingerprint, claim, plan):
    summary, actions, quarantine, accepted, silver = plan
    batch = row.BATCH_ID
    require(not silver["batch_blocked"], "A batch block prevents publication and completion.")
    if claim is None:
        directory = ROOT / "run_receipts" / SOURCE
        directory.mkdir(parents=True, exist_ok=True)
        require(current_versions() == versions, "Tables changed while planning. Preview again.")
        claim_fn = claim_batch if version("fabric_dq") == "0.1.2" else p.claim_batch
        claim = claim_fn(spark, batch, source_table=SOURCE)
        require(claim is not None, "This run did not acquire the batch.")
        receipt = dict(claim=claim, versions=versions, config=fingerprint)
        path = receipt_path(claim)
        path.write_text(json.dumps(receipt), encoding="utf-8")
        require(
            json.loads(path.read_text(encoding="utf-8")) == receipt,
            "Could not verify the saved claim.",
        )
    else:
        require(read_claim(row) == claim, "The recovery claim changed.")
        if latest(BRONZE) != versions["bronze"]:
            require(
                same_snapshot(accepted, spark.table(BRONZE)),
                "Bronze differs from both the original version and the planned result. Stop for reconciliation.",
            )
    p.persist_event_ledger_actions(spark, actions)
    if summary["quarantine_events"]:
        p.write_quarantine_records(spark, quarantine)
    p.persist_incremental_bronze(spark, accepted, batch, source_table=SOURCE)
    p.finalize_event_ledger_batch(
        spark, batch, source_table=SOURCE, current_state_table_name=BRONZE
    )
    # The plan always uses today's Silver snapshot, including on a retry.
    actual = latest(SILVER) if spark.catalog.tableExists(SILVER) else None
    require(actual == versions["silver"], "Silver changed during the run. Review before resuming.")
    p.persist_silver_publication(spark, silver, create_if_missing=actual is None)
    p.complete_batch(
        spark, claim, batch_outcome="SUCCESS", expected_event_count=summary["unique_events"]
    )
    return dict(summary, status="COMPLETED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6 · Select the next batch
# 
# The manifest determines processing order. The checkpoint tracks source discovery only. An unfinished batch blocks later files.

# CELL ********************

def process_orders():
    require(MODE in {"PREVIEW", "DISCOVER", "RUN", "RESUME"}, "Unknown mode.")
    require(type(BATCH_PUBLISH_BLOCKED) is bool, "BATCH_PUBLISH_BLOCKED must be boolean.")
    if MODE in {"RUN", "RESUME"}:
        require(not BATCH_PUBLISH_BLOCKED, "Batch blocked. No claims or writes.")
    contract, context, suites, fingerprint = load_setup()
    manifest = spark.table(MANIFEST).where(F.col("SOURCE_TABLE") == SOURCE)
    baseline = manifest.orderBy("REC_RETRIEV_DATE", "BATCH_ID").first()
    require(
        baseline and baseline.STATUS == "COMPLETED" and baseline.BATCH_OUTCOME == "SUCCESS",
        "Confirm the completed baseline in the Orders manifest.",
    )
    active = manifest.where(
        ~F.coalesce(F.col("STATUS").isin("COMPLETED", "DISCOVERED"), F.lit(False))
    ).take(2)
    claim = None
    if MODE == "RESUME":
        require(
            CONFIRM_PRIOR_RUN_STOPPED is True
            and len(active) == 1
            and active[0].STATUS == "PROCESSING"
            and active[0].BATCH_ID == EXPECTED_BATCH_ID,
            "Resume only the named PROCESSING batch after the original run has stopped.",
        )
        row = active[0]
    else:
        if active:
            print("Active or unexpected status", active[0].STATUS, active[0].BATCH_ID)
            require(MODE == "PREVIEW", "Another batch is unfinished. Review it before continuing.")
            return dict(status="REVIEW_ACTIVE", batch_id=active[0].BATCH_ID)
        discovery = p.discover_and_register_batches(
            spark, SOURCE, contract["batch"], preview_only=MODE == "PREVIEW"
        )
        print("Discovery", discovery)
        if MODE == "DISCOVER":
            return discovery
        if MODE == "PREVIEW" and discovery["new_batch_count"]:
            print(
                "Use DISCOVER to register new files, then PREVIEW again for the earliest pending file."
            )
            return dict(status="REGISTRATION_NEEDED", **discovery)
        row = p.get_pending_batches(spark, SOURCE).first()
        if row is None:
            return dict(status="NO_PENDING_BATCH")
    batch = row.BATCH_ID
    print("Selected", row.SOURCE_FILE_PATH, batch)
    require(
        not EXPECTED_BATCH_ID or batch == EXPECTED_BATCH_ID,
        "The next file differs from the requested batch.",
    )
    require(
        p.generate_batch_id(SOURCE, row.SOURCE_FILE_PATH, contract["batch"]) == batch,
        "Manifest identity differs from the contract.",
    )
    versions = current_versions()
    if MODE == "RESUME":
        claim, saved = restore(row, fingerprint)
        versions.update(source=saved["source"], bronze=saved["bronze"])
    with ExitStack() as stack:
        plan = make_plan(stack, row, versions, contract, context, suites)
        if batch == RETRY_ID and EXPECTED_BATCH_ID == RETRY_ID and MODE in {"PREVIEW", "RUN"}:
            actual = {r.SURROGATE_KEY: (r.EVENT_STATUS, r.STATUS_REASON)
                      for r in plan[1].select("SURROGATE_KEY", "EVENT_STATUS", "STATUS_REASON").take(10)}
            expected = {
                **dict.fromkeys(("0006", "0007", "0008"), ("HELD", "INVALID_LIFECYCLE")),
                **dict.fromkeys(("0009", "0012", "0013", "0014"), ("APPLIED", "ACCEPT_PASS")),
                **dict.fromkeys(("0010", "0011"), ("QUARANTINED", "QUARANTINE_EVENT")),
            }
            require(
                actual == expected and plan[0]["unique_events"] == 9
                and plan[0]["bronze_snapshot_rows"] == 9
                and plan[0]["silver_upsert_candidates"] == 9 and plan[0]["silver_withdrawals"] == 0
                and not plan[0]["publication_blocked"],
                "The planned outcomes changed since the Fabric preview. Review before claiming."
            )
        if MODE == "PREVIEW":
            return dict(plan[0], status="PREVIEW")
        print("Writing batch", batch)
        return commit_plan(row, versions, fingerprint, claim, plan)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7 · Execute the selected mode
# 
# Check the installed package version, selected filename, event outcomes and final status below. Only RUN and RESUME can publish orders. A successful batch can include held and quarantined events. Review those outcomes independently.

# CELL ********************

RETRY_ID = "82d4499c4549dd1b4c05ec255bb85b8c52953626efed349ebcad3538785f7da7"


def check_first_retry():
    scoped = (F.col("SOURCE_TABLE") == SOURCE) & (F.col("BATCH_ID") == RETRY_ID)
    rows = spark.table(MANIFEST).where(scoped).select(
        "SOURCE_FILE_PATH", "STATUS", "STARTED_AT", "COMPLETED_AT",
        "BATCH_OUTCOME", "ERROR_MESSAGE"
    ).take(2)
    require(len(rows) == 1, "Expected exactly one manifest entry. Stop and review.")
    row = rows[0]
    ledger_rows = spark.table(LEDGER).where(scoped).count()
    bronze_rows = spark.table(BRONZE).where(F.col("LAST_EVENT_BATCH_ID") == RETRY_ID).count()
    print("Manifest", row.STATUS, "Started", row.STARTED_AT, "Outcome", row.BATCH_OUTCOME)
    print("Existing events for this batch in ledger", ledger_rows, "and Bronze", bronze_rows)
    require(
        row.SOURCE_FILE_PATH == "Order202611230105HM.xlsx"
        and row.STATUS == "DISCOVERED"
        and all(row[name] is None for name in (
            "STARTED_AT", "COMPLETED_AT", "BATCH_OUTCOME", "ERROR_MESSAGE"
        ))
        and ledger_rows == 0 and bronze_rows == 0,
        "Stop. This batch is no longer an untouched DISCOVERED file. Review before retrying."
    )


first_retry = EXPECTED_BATCH_ID == RETRY_ID and MODE in {"PREVIEW", "RUN"}
if first_retry:
    check_first_retry()
orders_result = process_orders()
print(json.dumps(orders_result, indent=2))
if first_retry and orders_result.get("status") == "PREVIEW":
    print("READY_TO_RETRY • Check the event decisions against the prior preview.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

batch_id = EXPECTED_BATCH_ID

print("1. Batch manifest")
display(
    spark.table("dq_batch_manifest")
    .filter(F.col("BATCH_ID") == batch_id)
    .select("STATUS", "BATCH_OUTCOME", "COMPLETED_AT")
)

print("2. Event ledger")
display(
    spark.table("dq_event_ledger")
    .filter(F.col("BATCH_ID") == batch_id)
    .groupBy("EVENT_STATUS", "STATUS_REASON")
    .count()
)

print("3. Quarantine")
display(
    spark.table("dq_quarantine")
    .filter(F.col("BATCH_ID") == batch_id)
    .select("SOURCE_RECORD_ID", "FAILED_RULE_IDS", "RESOLUTION_STATUS")
)

print("4. Bronze rows:", spark.table("bronze_orders_current").count())
print("5. Silver rows:", spark.table("silver_orders").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
