SCHEDULED_DAG_DOC = """
### Optima Datamart ETL Pipeline (Scheduled)

Automated orchestration for Project Optima reporting datamarts.

#### Configuration:
- **business_date**: Process cut-off date (ISO `YYYY-MM-DD`). Resolved based on the datamart's cadence:
  monthly DAGs default to execution date T in Asia/Manila, matching Spark's internal
  `ADD_MONTHS(..., -1)`, while daily DAGs default to T-1 (yesterday).

#### Scheduled CIC runs:
- The per-DAG cron in `optima_mwaa.yml` defines when Airflow starts a run.
  The calendar check uses `business_days` to skip dates outside the pipeline's allowed business days.
- `automated_cic_customer` runs on the first and third business days of each month (BD1 and BD3).
- `automated_cic_loan` runs only on the first business day of each month (BD1); BD3 is skipped.
- A skipped day still has a DagRun, but its EMR and validation tasks do not run. Airflow may
  display the DagRun as successful when its terminal tasks are skipped.
- The configured cron must include each allowed date. The example cron in the README
  covers days 1–10; if an allowed day falls outside the deployed cron window, Airflow will not
  create a scheduled run for it.
- Supplying `business_date` in `dag_run.conf` also changes the date tested by the calendar check.
  Use the companion manual DAG to rerun without the calendar check.
"""

MANUAL_DAG_DOC = """
### Optima Datamart ETL Pipeline (Manual / Ad-Hoc)

On-demand companion DAG for ad-hoc reprocessing, backfills, and testing.

#### How to Run:
Trigger via the Airflow UI (**Trigger DAG with config**) or Airflow CLI/API:

```json
{
  "business_date": "YYYY-MM-DD"
}
```

- **`business_date`**: (Optional) Target business date to process.
  Defaults to the datamart's cadence default (T for monthly, T-1 for daily) in `Asia/Manila` if omitted.
- The CIC Loan manual DAG defaults to Spark job `automated_cic_loan_info_adhoc`; its scheduled
  DAG continues to use `automated_cic_loan_info`. Manual runs do not trigger validation.
- **`<step_name>_job_name`** or **`job_name`**: (Optional) Override the manual Spark job for a run.
  The step-specific value takes precedence over the general value and the configured default.
"""

VALIDATION_DAG_DOC = """
### Optima Datamart Validation Pipeline (Data Quality)

Executes platform data quality (DQ) assertions via `DQJob` on an ad-hoc EMR cluster.

#### Configuration:
Configured independently via `optima_dm_validation_config.yml`.

#### Execution Modes:
1. **Automated Trigger**: Triggered downstream by active scheduled datamart DAGs upon successful ETL completion.
2. **Manual Run**: Trigger via Airflow UI with custom target date:

```json
{
  "business_date": "YYYY-MM-DD"
}
```

- **`business_date`**: (Optional) Target business date to validate.
  Defaults to the datamart's cadence default in `Asia/Manila` if omitted.
"""

MONTHLY_HISTORICAL_DOC = """
### Optima Monthly Datamart Historical Backfill

Executes historical backfill for a single monthly datamart table across a list of dates
within a single DagRun, reusing a single on-demand EMR cluster.

#### How to Run:
Trigger via the Airflow UI (**Trigger DAG with config**):

```json
{
  "table": "automated_cic_customer",
  "dates_to_process": ["2026-02-01", "2026-03-01", "2026-04-01"]
}
```

#### Parameters:

- **`table`**: Required, single configured monthly table name, such as
  `automated_cic_customer` or `automated_cic_loan`.
- **`dates_to_process`**: Required, non-empty list of ISO business dates (`YYYY-MM-DD`) in ascending order.
  Supply one date per month. Duplicate dates and multiple dates within the same month are rejected.
- Empty configuration is rejected. `tables`, `start_date`, and `end_date` are not accepted.

For CIC tables, each supplied date processes the previous month's snapshot. The example above
backfills January, February, and March 2026. Use the first calendar day of the following month;
it does not need to be a business day because historical runs bypass the calendar gate.
Only the listed dates are processed; gaps between them are not filled automatically.

To resume after a failure on `2026-03-01`, resubmit only the failed and remaining dates:

```json
{
  "table": "automated_cic_customer",
  "dates_to_process": ["2026-03-01", "2026-04-01"]
}
```

The February snapshot is already complete, so it is not submitted again. Each listed date is passed
to Spark as that step's `business_date`.

#### Sequencing:

Listed dates run in chronological order, finishing the selected table's jobs before advancing.
The work runs within one DagRun on one EMR cluster. A failure stops further processing and initiates
cluster cleanup; resume by triggering a new run with only the failed and remaining dates listed.
"""

DAILY_HISTORICAL_DOC = """
### Optima Daily Datamart Historical Backfill

Executes historical backfill for one or more daily datamart tables across an inclusive
date range within a single DagRun, reusing a single on-demand EMR cluster.

#### How to Run:
Trigger via the Airflow UI (**Trigger DAG with config**):

```json
{
  "tables": ["booking_volume", "daily_app_reassignment"],
  "start_date": "2026-01-01",
  "end_date": "2026-01-31"
}
```

#### Parameters:

- **`tables`**: Required, non-empty list of configured daily table names, with no duplicates.
  The example names must be enabled in the catalog before use.
- **`start_date`** and **`end_date`**: Required ISO dates (`YYYY-MM-DD`), inclusive.
  Every calendar date in the range is processed; `start_date` must not be after `end_date`.
- Dates are used directly, without a T-1 adjustment. Empty configuration is rejected.
  `dates_to_process` is not accepted; the daily date list is generated from the range.

To resume from January 15 after fixing a failure, move `start_date` to the failed date:

```json
{
  "tables": ["booking_volume", "daily_app_reassignment"],
  "start_date": "2026-01-15",
  "end_date": "2026-01-31"
}
```

This processes January 15 through January 31, including every selected table on January 15,
even if a table already succeeded on that date. Each date is passed to Spark as that step's
`business_date`.

#### Sequencing:

Dates run in chronological order. All selected tables for one date finish before the next date starts.
The work runs within one DagRun on one EMR cluster. A failure stops further processing and initiates
cluster cleanup; resume by triggering a new run with `start_date` set to the failed date.
"""

MIGRATION_DAG_DOC = """
### Optima Datamart Schema Migration

Runs one configured schema migration on an on-demand EMR cluster.

See the repository README for trigger configuration, backup handling, and rollback instructions.
"""

ROLLBACK_MIGRATION_DAG_DOC = """
### Optima Datamart Schema Migration Rollback

Restores one Optima datamart table from a migration backup on an on-demand EMR cluster.

See the repository README for trigger configuration and backup selection behavior.
"""
