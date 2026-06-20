# Financial Aggregations - Business Metrics DAG
# Computing portfolio performance, rankings, and daily summaries
# Author: Lucas Coutinho Boros
# Updated: 2026-06-17

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email

# Configuring logger
log = logging.getLogger(__name__)

ALERT_EMAIL = "intelligencematteo@gmail.com"


def failure_alert(context):
    """Sending email alert when an aggregation task fails."""
    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id
    task_id = task_instance.task_id
    execution_date = context.get("execution_date")
    exception = context.get("exception")
    log_url = task_instance.log_url

    subject = f"[Airflow ALERT] Aggregation failed: {task_id}"

    body = f"""
    <h3>Aggregation Task Failure</h3>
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
    log.info("Aggregation alert email sent to %s", ALERT_EMAIL)


DEFAULT_ARGS = {
    "owner": "lucas",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email": [ALERT_EMAIL],
    "email_on_failure": True,
    "email_on_retry": False,
    "on_failure_callback": failure_alert,
}


@dag(
    dag_id="financial_aggregations",
    description="Business metric aggregations for financial data warehouse",
    schedule=None,  # Triggered by DAG 2 after quality checks pass
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["finance", "aggregation", "analytics"],
)
def financial_aggregations():

    @task()
    def create_aggregation_tables() -> None:
        """Creating aggregation tables if they do not exist.

        Three tables serve different analytical purposes:
        - daily_summary: snapshot of each trading day
        - portfolio_performance: overall portfolio health metrics
        - volatility_ranking: risk ranking across all assets
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")

        hook.run("""
            CREATE TABLE IF NOT EXISTS daily_summary (
                id SERIAL PRIMARY KEY,
                date DATE NOT NULL,
                best_ticker VARCHAR(20),
                best_return NUMERIC(8,4),
                worst_ticker VARCHAR(20),
                worst_return NUMERIC(8,4),
                total_volume BIGINT,
                avg_return NUMERIC(8,4),
                tickers_positive INT,
                tickers_negative INT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(date)
            );
        """)

        hook.run("""
            CREATE TABLE IF NOT EXISTS portfolio_performance (
                id SERIAL PRIMARY KEY,
                calculation_date DATE NOT NULL,
                avg_daily_return NUMERIC(8,4),
                avg_volatility NUMERIC(8,4),
                max_volatility_ticker VARCHAR(20),
                max_volatility NUMERIC(8,4),
                min_volatility_ticker VARCHAR(20),
                min_volatility NUMERIC(8,4),
                sharpe_proxy NUMERIC(8,4),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(calculation_date)
            );
        """)

        hook.run("""
            CREATE TABLE IF NOT EXISTS volatility_ranking (
                id SERIAL PRIMARY KEY,
                ranking_date DATE NOT NULL,
                ticker VARCHAR(20) NOT NULL,
                rank INT NOT NULL,
                avg_volatility NUMERIC(8,4),
                avg_return NUMERIC(8,4),
                return_per_risk NUMERIC(8,4),
                classification VARCHAR(20),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(ranking_date, ticker)
            );
        """)

        log.info("Aggregation tables verified/created successfully")

    @task()
    def daily_summary() -> None:
        """Computing daily trading summary across all assets.

        For each date in the dataset, identifies the best and worst
        performing assets, total market volume, and the split between
        positive and negative returns. This is the kind of report
        a trading desk reviews every morning.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")

        # Using a CTE to rank performance per day
        hook.run("""
            INSERT INTO daily_summary
                (date, best_ticker, best_return, worst_ticker, worst_return,
                 total_volume, avg_return, tickers_positive, tickers_negative)
            SELECT
                sp.date,
                best.ticker AS best_ticker,
                best.daily_return AS best_return,
                worst.ticker AS worst_ticker,
                worst.daily_return AS worst_return,
                SUM(sp.volume) AS total_volume,
                ROUND(AVG(sp.daily_return)::numeric, 4) AS avg_return,
                SUM(CASE WHEN sp.daily_return > 0 THEN 1 ELSE 0 END),
                SUM(CASE WHEN sp.daily_return < 0 THEN 1 ELSE 0 END)
            FROM stock_prices sp
            JOIN (
                SELECT DISTINCT ON (date) date, ticker, daily_return
                FROM stock_prices
                WHERE daily_return IS NOT NULL
                ORDER BY date, daily_return DESC
            ) best ON sp.date = best.date
            JOIN (
                SELECT DISTINCT ON (date) date, ticker, daily_return
                FROM stock_prices
                WHERE daily_return IS NOT NULL
                ORDER BY date, daily_return ASC
            ) worst ON sp.date = worst.date
            WHERE sp.daily_return IS NOT NULL
            GROUP BY sp.date, best.ticker, best.daily_return,
                     worst.ticker, worst.daily_return
            ON CONFLICT (date)
            DO UPDATE SET
                best_ticker      = EXCLUDED.best_ticker,
                best_return      = EXCLUDED.best_return,
                worst_ticker     = EXCLUDED.worst_ticker,
                worst_return     = EXCLUDED.worst_return,
                total_volume     = EXCLUDED.total_volume,
                avg_return       = EXCLUDED.avg_return,
                tickers_positive = EXCLUDED.tickers_positive,
                tickers_negative = EXCLUDED.tickers_negative;
        """)

        log.info("Daily summary aggregation complete")

    @task()
    def portfolio_performance() -> None:
        """Computing overall portfolio performance metrics.

        Calculates aggregate statistics across all tracked assets:
        average return, average volatility, most/least volatile assets,
        and a simplified Sharpe ratio proxy (return / volatility).

        The Sharpe ratio proxy is NOT a real Sharpe ratio (which requires
        the risk-free rate). It is return-per-unit-of-risk, useful for
        relative comparison within the portfolio.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")

        hook.run("""
            INSERT INTO portfolio_performance
                (calculation_date, avg_daily_return, avg_volatility,
                 max_volatility_ticker, max_volatility,
                 min_volatility_ticker, min_volatility, sharpe_proxy)
            SELECT
                CURRENT_DATE AS calculation_date,
                agg.avg_ret,
                agg.avg_vol,
                max_vol.ticker,
                max_vol.vol,
                min_vol.ticker,
                min_vol.vol,
                CASE
                    WHEN agg.avg_vol > 0
                    THEN ROUND((agg.avg_ret / agg.avg_vol)::numeric, 4)
                    ELSE 0
                END
            FROM (
                SELECT
                    ROUND(AVG(daily_return)::numeric, 4) AS avg_ret,
                    ROUND(AVG(volatility_30)::numeric, 4) AS avg_vol
                FROM stock_prices
                WHERE daily_return IS NOT NULL
            ) agg
            CROSS JOIN (
                SELECT ticker, ROUND(AVG(volatility_30)::numeric, 4) AS vol
                FROM stock_prices
                WHERE volatility_30 IS NOT NULL
                GROUP BY ticker
                ORDER BY vol DESC
                LIMIT 1
            ) max_vol
            CROSS JOIN (
                SELECT ticker, ROUND(AVG(volatility_30)::numeric, 4) AS vol
                FROM stock_prices
                WHERE volatility_30 IS NOT NULL
                GROUP BY ticker
                ORDER BY vol ASC
                LIMIT 1
            ) min_vol
            ON CONFLICT (calculation_date)
            DO UPDATE SET
                avg_daily_return       = EXCLUDED.avg_daily_return,
                avg_volatility         = EXCLUDED.avg_volatility,
                max_volatility_ticker  = EXCLUDED.max_volatility_ticker,
                max_volatility         = EXCLUDED.max_volatility,
                min_volatility_ticker  = EXCLUDED.min_volatility_ticker,
                min_volatility         = EXCLUDED.min_volatility,
                sharpe_proxy           = EXCLUDED.sharpe_proxy;
        """)

        log.info("Portfolio performance aggregation complete")

    @task()
    def volatility_ranking() -> None:
        """Ranking all assets by risk-adjusted return.

        For each asset, computes average volatility and average return
        over the full dataset, then ranks by return-per-risk ratio.
        Assets are classified into risk tiers:
        - low_risk: volatility below 1%
        - medium_risk: volatility between 1% and 3%
        - high_risk: volatility above 3%

        This classification is simplified for portfolio context.
        Production systems would use VaR, CVaR, or beta calculations.
        """
        hook = PostgresHook(postgres_conn_id="postgres_dw")

        hook.run("""
            INSERT INTO volatility_ranking
                (ranking_date, ticker, rank, avg_volatility,
                 avg_return, return_per_risk, classification)
            SELECT
                CURRENT_DATE AS ranking_date,
                ticker,
                ROW_NUMBER() OVER (
                    ORDER BY
                        CASE WHEN AVG(volatility_30) > 0
                             THEN AVG(daily_return) / AVG(volatility_30)
                             ELSE 0
                        END DESC
                ) AS rank,
                ROUND(AVG(volatility_30)::numeric, 4) AS avg_volatility,
                ROUND(AVG(daily_return)::numeric, 4) AS avg_return,
                CASE
                    WHEN AVG(volatility_30) > 0
                    THEN ROUND((AVG(daily_return) / AVG(volatility_30))::numeric, 4)
                    ELSE 0
                END AS return_per_risk,
                CASE
                    WHEN AVG(volatility_30) < 1 THEN 'low_risk'
                    WHEN AVG(volatility_30) < 3 THEN 'medium_risk'
                    ELSE 'high_risk'
                END AS classification
            FROM stock_prices
            WHERE daily_return IS NOT NULL
            AND volatility_30 IS NOT NULL
            GROUP BY ticker
            ON CONFLICT (ranking_date, ticker)
            DO UPDATE SET
                rank             = EXCLUDED.rank,
                avg_volatility   = EXCLUDED.avg_volatility,
                avg_return       = EXCLUDED.avg_return,
                return_per_risk  = EXCLUDED.return_per_risk,
                classification   = EXCLUDED.classification;
        """)

        log.info("Volatility ranking aggregation complete")

    @task()
    def aggregation_summary() -> None:
        """Logging final aggregation report with row counts."""
        hook = PostgresHook(postgres_conn_id="postgres_dw")

        ds = hook.get_first("SELECT COUNT(*) FROM daily_summary;")[0]
        pp = hook.get_first("SELECT COUNT(*) FROM portfolio_performance;")[0]
        vr = hook.get_first("SELECT COUNT(*) FROM volatility_ranking;")[0]

        log.info("=" * 60)
        log.info("AGGREGATION SUMMARY")
        log.info("=" * 60)
        log.info("Daily summary rows:          %d", ds)
        log.info("Portfolio performance rows:   %d", pp)
        log.info("Volatility ranking rows:      %d", vr)
        log.info("=" * 60)
        log.info("ALL AGGREGATIONS COMPLETE")

    # Defining task dependencies
    # create tables first, then 3 aggregations in parallel, then summary
    tables = create_aggregation_tables()
    ds = daily_summary()
    pp = portfolio_performance()
    vr = volatility_ranking()
    summary = aggregation_summary()

    tables >> [ds, pp, vr] >> summary


# Instantiating the DAG
financial_aggregations()