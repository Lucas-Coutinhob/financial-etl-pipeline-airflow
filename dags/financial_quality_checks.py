# Financial Quality Checks - Data Validation DAG
# Validating data integrity after ETL load before aggregation
# Author: Lucas Coutinho Boros
# Updated: 2026-06-17

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email

# Configuring logger
log = logging.getLogger(__name__)

ALERT_EMAIL = "intelligencematteo@gmail.com"

# Quality thresholds - configurable parameters
# In production, these would be Airflow Variables editable via UI
THRESHOLDS = {
    "min_tickers": 6,              # Minimum tickers expected per run
    "max_null_pct": 5.0,           # Maximum allowed null percentage
    "max_stale_days": 5,           # Maximum days without fresh data
    "min_volume": 0,               # Minimum volume (0 = no trading)
}


def failure_alert(context):
    """Sending email alert when a quality check fails."""
    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id
    task_id = task_instance.task_id
    execution_date = context.get("execution_date")
    exception = context.get("exception")
    log_url = task_instance.log_url

    subject = f"[DATA QUALITY ALERT] Check failed: {task_id}"

    body = f"""
    <h3>Data Quality Check Failed</h3>
    <p><strong>DAG:</strong> {dag_id}</p>
    <p><strong>Check:</strong> {task_id}</p>
    <p><strong>Execution Date:</strong> {execution_date}</p>
    <p><strong>Failure Reason:</strong> {exception}</p>
    <p><a href="{log_url}">View Full Log</a></p>
    <hr>
    <p><em>This alert means data loaded by the ETL pipeline
    did not pass quality validation. The aggregation DAG
    will NOT run until this is resolved.</em></p>
    """

    send_email(
        to=ALERT_EMAIL,
        subject=subject,
        html_content=body,
    )
    log.info("Quality alert email sent to %s", ALERT_EMAIL)


DEFAULT_ARGS = {
    "owner": "lucas",
    "retries": 0,
    "email": [ALERT_EMAIL],
    "email_on_failure": True,
    "email_on_retry": False,
    "on_failure_callback": failure_alert,
}


@dag(
    dag_id="financial_quality_checks",
    description="Data quality validation for financial data warehouse",
    schedule=None,  # Triggered by DAG 1, not scheduled independently
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["finance", "quality", "validation"],
)
def financial_quality_checks():

    @task()
    def check_row_count() -> dict:
        """Checking if minimum number of tickers were loaded.

        This is the most basic quality check - did the extraction
        actually return data? If the API was down or rate-limited,
        we might get fewer tickers than expected.

        Returns a summary dict passed to downstream tasks via XCom.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")
        result = hook.get_first("""
            SELECT
                COUNT(DISTINCT ticker) as ticker_count,
                COUNT(*) as total_rows
            FROM stock_prices
            WHERE created_at >= NOW() - INTERVAL '2 days';
        """)

        ticker_count = result[0]
        total_rows = result[1]

        log.info("Found %d tickers with %d total rows in last 2 days",
                 ticker_count, total_rows)

        if ticker_count < THRESHOLDS["min_tickers"]:
            raise ValueError(
                f"Row count check FAILED: expected >= {THRESHOLDS['min_tickers']} "
                f"tickers, found {ticker_count}"
            )

        log.info("Row count check PASSED")
        return {"ticker_count": ticker_count, "total_rows": total_rows}

    @task()
    def check_null_prices() -> dict:
        """Checking for excessive null values in price columns.

        Null prices indicate extraction issues - the API returned
        incomplete data. A small percentage is tolerable (weekends,
        holidays), but above the threshold suggests a systemic problem.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")
        result = hook.get_first("""
            SELECT
                COUNT(*) as total_rows,
                SUM(CASE WHEN close IS NULL THEN 1 ELSE 0 END) as null_close,
                SUM(CASE WHEN volume IS NULL THEN 1 ELSE 0 END) as null_volume
            FROM stock_prices
            WHERE created_at >= NOW() - INTERVAL '2 days';
        """)

        total = result[0]
        null_close = result[1]
        null_volume = result[2]

        if total == 0:
            raise ValueError("Null check FAILED: no rows found in last 2 days")

        null_pct = (null_close / total) * 100

        log.info("Null close: %d/%d (%.2f%%), Null volume: %d/%d",
                 null_close, total, null_pct, null_volume, total)

        if null_pct > THRESHOLDS["max_null_pct"]:
            raise ValueError(
                f"Null check FAILED: {null_pct:.2f}% null close prices "
                f"exceeds threshold of {THRESHOLDS['max_null_pct']}%"
            )

        log.info("Null prices check PASSED")
        return {"null_close_pct": round(null_pct, 2)}

    @task()
    def check_negative_prices() -> dict:
        """Checking for negative price values.

        Stock prices cannot be negative. If found, it means
        corrupted data entered the pipeline - either from the API
        or from a transformation bug. This check has zero tolerance.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")
        result = hook.get_first("""
            SELECT COUNT(*) as negative_count
            FROM stock_prices
            WHERE (close < 0 OR open < 0 OR high < 0 OR low < 0)
            AND created_at >= NOW() - INTERVAL '2 days';
        """)

        negative_count = result[0]

        log.info("Found %d rows with negative prices", negative_count)

        if negative_count > 0:
            raise ValueError(
                f"Negative price check FAILED: found {negative_count} rows "
                f"with negative prices - data is corrupted"
            )

        log.info("Negative prices check PASSED")
        return {"negative_count": negative_count}

    @task()
    def check_volume_anomaly() -> dict:
        """Checking for zero-volume entries on trading days.

        A stock with zero volume on a weekday means either the market
        was closed (holiday) or the API returned incomplete data.
        We flag it as a warning, not a hard failure, because holidays
        are legitimate zero-volume days.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")
        records = hook.get_records("""
            SELECT ticker, date, volume
            FROM stock_prices
            WHERE volume = 0
            AND created_at >= NOW() - INTERVAL '2 days'
            AND EXTRACT(DOW FROM date) BETWEEN 1 AND 5;
        """)

        zero_volume_count = len(records)

        if zero_volume_count > 0:
            for row in records:
                log.warning("Zero volume detected: %s on %s", row[0], row[1])

        log.info("Volume anomaly check complete - %d zero-volume entries",
                 zero_volume_count)

        # Warning only, not a failure - holidays cause legitimate zeros
        return {"zero_volume_entries": zero_volume_count}

    @task()
    def check_date_freshness() -> dict:
        """Checking if the most recent data is within acceptable age.

        Stale data means the pipeline ran but extracted old records,
        or the API is serving cached data. In production, this catches
        scenarios where the data source is lagging without errors.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")
        result = hook.get_first("""
            SELECT MAX(date) as latest_date
            FROM stock_prices;
        """)

        latest_date = result[0]

        if latest_date is None:
            raise ValueError("Freshness check FAILED: no data found")

        from datetime import date
        days_stale = (date.today() - latest_date).days

        log.info("Most recent data: %s (%d days old)", latest_date, days_stale)

        if days_stale > THRESHOLDS["max_stale_days"]:
            raise ValueError(
                f"Freshness check FAILED: latest data is {days_stale} days old, "
                f"threshold is {THRESHOLDS['max_stale_days']} days"
            )

        log.info("Date freshness check PASSED")
        return {"latest_date": str(latest_date), "days_stale": days_stale}

    @task()
    def quality_summary(
        row_count: dict,
        null_check: dict,
        negative_check: dict,
        volume_check: dict,
        freshness_check: dict,
    ) -> None:
        """Consolidating all quality check results into a single summary.

        This task only runs if ALL upstream checks passed (or returned
        warnings). It logs a unified report and serves as a gate
        before triggering aggregations.
        """
        log.info("=" * 60)
        log.info("QUALITY CHECK SUMMARY")
        log.info("=" * 60)
        log.info("Tickers loaded:      %d", row_count["ticker_count"])
        log.info("Total rows:          %d", row_count["total_rows"])
        log.info("Null close pct:      %.2f%%", null_check["null_close_pct"])
        log.info("Negative prices:     %d", negative_check["negative_count"])
        log.info("Zero volume entries: %d", volume_check["zero_volume_entries"])
        log.info("Latest data:         %s (%d days old)",
                 freshness_check["latest_date"], freshness_check["days_stale"])
        log.info("=" * 60)
        log.info("ALL QUALITY CHECKS PASSED - safe to aggregate")

    # Triggering DAG 3 after all quality checks pass
    trigger_aggregations = TriggerDagRunOperator(
        task_id="trigger_aggregations",
        trigger_dag_id="financial_aggregations",
        wait_for_completion=False,
        reset_dag_run=True,
    )

    # Defining task dependencies
    # All 5 checks run in PARALLEL (no dependencies between them)
    # Then converge into quality_summary
    # Then trigger DAG 3
    rc = check_row_count()
    nc = check_null_prices()
    np = check_negative_prices()
    va = check_volume_anomaly()
    df = check_date_freshness()

    summary = quality_summary(rc, nc, np, va, df)
    summary >> trigger_aggregations


# Instantiating the DAG
financial_quality_checks()