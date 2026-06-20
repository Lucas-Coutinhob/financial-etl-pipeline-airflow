# Financial ETL Pipeline - Daily DAG (v2)
# Extracting, transforming, and loading stock price data from Yahoo Finance
# Added: email alerts on failure, DAG trigger chaining
# Author: Lucas Coutinho Boros
# Updated: 2026-06-17

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pandas as pd
import yfinance as yf
from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email

# Configuring logger
log = logging.getLogger(__name__)

# Defining target tickers
TICKERS = [
    "CRPT11.SA",  # Hashdex Crypto ETF - B3
    "BOTZ",       # Global X Robotics ETF - NYSE
    "PETR4.SA",   # Petrobras - B3
    "VALE3.SA",   # Vale - B3
    "ITUB4.SA",   # Itau Unibanco - B3
    "AAPL",       # Apple - NASDAQ
    "NVDA",       # NVIDIA - NASDAQ
    "SPY",        # S&P 500 ETF - NYSE
]

ALERT_EMAIL = "intelligencematteo@gmail.com"


def failure_alert(context):
    """Sending email alert when a task fails.

    The 'context' parameter is automatically injected by Airflow
    and contains metadata about the failed task: which DAG, which task,
    when it failed, the exception message, and the log URL.

    This function is called via on_failure_callback - Airflow executes it
    automatically whenever a task transitions to 'failed' state.
    """
    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id
    task_id = task_instance.task_id
    execution_date = context.get("execution_date")
    exception = context.get("exception")
    log_url = task_instance.log_url

    subject = f"[Airflow ALERT] Task failed: {task_id} in {dag_id}"

    body = f"""
    <h3>Task Failure Alert</h3>
    <p><strong>DAG:</strong> {dag_id}</p>
    <p><strong>Task:</strong> {task_id}</p>
    <p><strong>Execution Date:</strong> {execution_date}</p>
    <p><strong>Error:</strong> {exception}</p>
    <p><a href="{log_url}">View Full Log</a></p>
    """

    send_email(
        to=ALERT_EMAIL,
        subject=subject,
        html_content=body,
    )
    log.info("Failure alert email sent to %s", ALERT_EMAIL)


# Defining default DAG arguments
DEFAULT_ARGS = {
    "owner": "lucas",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": [ALERT_EMAIL],
    "email_on_failure": True,
    "email_on_retry": False,
    "on_failure_callback": failure_alert,
}


@dag(
    dag_id="financial_etl_daily",
    description="Daily ETL pipeline extracting stock prices from Yahoo Finance",
    schedule="0 23 * * 1-5",  # Running weekdays at 23:00 UTC (20:00 BRT)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["finance", "etl", "yfinance", "postgres"],
)
def financial_etl_daily():

    @task()
    def create_table() -> None:
        """Creating stock_prices table if it does not exist."""
        hook = PostgresHook(postgres_conn_id="postgres_dw")
        hook.run("""
            CREATE TABLE IF NOT EXISTS stock_prices (
                id SERIAL PRIMARY KEY,
                ticker VARCHAR(20) NOT NULL,
                date DATE NOT NULL,
                open NUMERIC(12,4),
                high NUMERIC(12,4),
                low NUMERIC(12,4),
                close NUMERIC(12,4),
                volume BIGINT,
                daily_return NUMERIC(8,4),
                ma_7 NUMERIC(12,4),
                ma_30 NUMERIC(12,4),
                volatility_30 NUMERIC(8,4),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(ticker, date)
            );
        """)
        log.info("Table stock_prices verified/created successfully")

    @task()
    def extract() -> str:
        """Extracting last 35 days of price data for all tickers via yfinance."""
        log.info("Starting extraction for %d tickers", len(TICKERS))

        end_date = datetime.today()
        start_date = end_date - timedelta(days=35)

        all_data = []

        for ticker in TICKERS:
            try:
                log.info("Downloading data for %s", ticker)
                df = yf.download(
                    ticker,
                    start=start_date.strftime("%Y-%m-%d"),
                    end=end_date.strftime("%Y-%m-%d"),
                    auto_adjust=True,
                    progress=False,
                )

                if df.empty:
                    log.warning("No data returned for %s - skipping", ticker)
                    continue

                # Flattening MultiIndex columns if present
                if isinstance(df.columns, pd.MultiIndex):
                    df.columns = df.columns.get_level_values(0)

                df = df.reset_index()
                df.columns = [c.lower() for c in df.columns]
                df["ticker"] = ticker
                all_data.append(df)
                log.info("Extracted %d rows for %s", len(df), ticker)

            except Exception as e:
                log.error("Failed to extract %s: %s", ticker, str(e))
                continue

        if not all_data:
            raise ValueError("No data extracted for any ticker")

        combined = pd.concat(all_data, ignore_index=True)
        log.info("Extraction complete - total rows: %d", len(combined))

        # Returning as JSON string via XCom
        return combined.to_json(orient="records", date_format="iso")

    @task()
    def transform(raw_json: str) -> str:
        """Transforming raw price data - calculating financial metrics."""
        log.info("Starting transformation")

        df = pd.read_json(raw_json, orient="records")
        df["date"] = pd.to_datetime(df["date"]).dt.date

        # Renaming columns to match database schema
        df = df.rename(columns={
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "volume": "volume",
        })

        # Selecting required columns
        df = df[["ticker", "date", "open", "high", "low", "close", "volume"]]
        df = df.sort_values(["ticker", "date"]).reset_index(drop=True)

        transformed_all = []

        for ticker in df["ticker"].unique():
            t_df = df[df["ticker"] == ticker].copy()

            # Calculating daily return percentage
            t_df["daily_return"] = t_df["close"].pct_change() * 100

            # Calculating 7-day and 30-day moving averages
            t_df["ma_7"] = t_df["close"].rolling(window=7, min_periods=1).mean()
            t_df["ma_30"] = t_df["close"].rolling(window=30, min_periods=1).mean()

            # Calculating 30-day rolling volatility (std of daily returns)
            t_df["volatility_30"] = (
                t_df["daily_return"].rolling(window=30, min_periods=2).std()
            )

            transformed_all.append(t_df)
            log.info("Transformed %d rows for %s", len(t_df), ticker)

        result = pd.concat(transformed_all, ignore_index=True)

        # Rounding numeric columns
        numeric_cols = ["open", "high", "low", "close",
                        "daily_return", "ma_7", "ma_30", "volatility_30"]
        result[numeric_cols] = result[numeric_cols].round(4)

        log.info("Transformation complete - total rows: %d", len(result))
        return result.to_json(orient="records", date_format="iso")

    @task()
    def load(transformed_json: str) -> None:
        """Loading transformed data into PostgreSQL data warehouse."""
        log.info("Starting load into postgres_dw")

        df = pd.read_json(transformed_json, orient="records")
        df["date"] = pd.to_datetime(df["date"]).dt.date

        hook = PostgresHook(postgres_conn_id="postgres_dw")
        conn = hook.get_conn()
        cursor = conn.cursor()

        # Inserting rows with upsert logic - updating on conflict
        upsert_sql = """
            INSERT INTO stock_prices
                (ticker, date, open, high, low, close, volume,
                 daily_return, ma_7, ma_30, volatility_30)
            VALUES
                (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ticker, date)
            DO UPDATE SET
                open          = EXCLUDED.open,
                high          = EXCLUDED.high,
                low           = EXCLUDED.low,
                close         = EXCLUDED.close,
                volume        = EXCLUDED.volume,
                daily_return  = EXCLUDED.daily_return,
                ma_7          = EXCLUDED.ma_7,
                ma_30         = EXCLUDED.ma_30,
                volatility_30 = EXCLUDED.volatility_30;
        """

        inserted = 0
        skipped = 0

        for _, row in df.iterrows():
            try:
                cursor.execute(upsert_sql, (
                    row["ticker"],
                    row["date"],
                    None if pd.isna(row["open"]) else float(row["open"]),
                    None if pd.isna(row["high"]) else float(row["high"]),
                    None if pd.isna(row["low"]) else float(row["low"]),
                    None if pd.isna(row["close"]) else float(row["close"]),
                    None if pd.isna(row["volume"]) else int(row["volume"]),
                    None if pd.isna(row["daily_return"]) else float(row["daily_return"]),
                    None if pd.isna(row["ma_7"]) else float(row["ma_7"]),
                    None if pd.isna(row["ma_30"]) else float(row["ma_30"]),
                    None if pd.isna(row["volatility_30"]) else float(row["volatility_30"]),
                ))
                inserted += 1
            except Exception as e:
                log.error("Failed to insert row %s %s: %s",
                          row["ticker"], row["date"], str(e))
                skipped += 1
                continue

        conn.commit()
        cursor.close()
        conn.close()

        log.info("Load complete - inserted/updated: %d, skipped: %d",
                 inserted, skipped)

    # Triggering DAG 2 after successful load
    trigger_quality_checks = TriggerDagRunOperator(
        task_id="trigger_quality_checks",
        trigger_dag_id="financial_quality_checks",
        wait_for_completion=False,
        reset_dag_run=True,
    )

    # Defining task dependencies
    table = create_table()
    raw = extract()
    transformed = transform(raw)
    loaded = load(transformed)
    table >> raw
    loaded >> trigger_quality_checks


# Instantiating the DAG
financial_etl_daily()