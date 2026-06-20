# Financial ETL Pipeline with Apache Airflow

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9.3-017CEE?logo=apacheairflow)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql)
![yfinance](https://img.shields.io/badge/yfinance-1.4.1-brightgreen)
![License](https://img.shields.io/badge/License-MIT-green)

Automated multi-DAG financial data pipeline orchestrated by Apache Airflow inside Docker, extracting real stock prices from Yahoo Finance, validating data quality, and computing business metrics in a PostgreSQL data warehouse.

---

## Business Context

Financial data pipelines are at the core of investment platforms, fintechs, and risk management systems. This project implements a production-grade workflow where raw market data is automatically collected, validated against quality rules, enriched with derived metrics, and aggregated into business-ready tables.

The pipeline tracks 8 assets across B3 (Brazilian stock exchange) and US markets, covering equity, ETF, and crypto-index instruments.

---

## Architecture

```
Docker Compose Environment
├── airflow-webserver     UI at localhost:8080
├── airflow-scheduler     DAG reading and task triggering
├── postgres-airflow      Airflow internal metadata database
└── postgres-dw           Financial data warehouse (port 5433)

DAG 1: financial_etl_daily (weekdays at 23:00 UTC)
├── create_table           Ensuring destination table exists
├── extract                Fetching 35 days of price history via yfinance
├── transform              Calculating daily return, MA7, MA30, volatility
├── load                   Upserting records into PostgreSQL
└── trigger_quality_checks Triggering DAG 2 via TriggerDagRunOperator

DAG 2: financial_quality_checks (triggered by DAG 1)
├── check_row_count        Minimum tickers loaded per run
├── check_null_prices      Null percentage below threshold
├── check_negative_prices  Zero tolerance for negative prices
├── check_volume_anomaly   Zero-volume detection on trading days
├── check_date_freshness   Data staleness within acceptable range
├── quality_summary        Consolidated validation report
└── trigger_aggregations   Triggering DAG 3 via TriggerDagRunOperator

DAG 3: financial_aggregations (triggered by DAG 2)
├── create_aggregation_tables  Ensuring destination tables exist
├── daily_summary              Best/worst assets, volume, return split
├── portfolio_performance      Avg return, volatility, Sharpe proxy
├── volatility_ranking         Risk-adjusted return ranking per asset
└── aggregation_summary        Final row count report
```

---

## Key Results

| Metric | Value |
|--------|-------|
| Assets tracked | 8 (B3 + NYSE + NASDAQ) |
| DAGs orchestrated | 3 (ETL, Quality, Aggregation) |
| Total tasks | 17 across all DAGs |
| Pipeline duration | ~30 seconds end-to-end (full chain) |
| Data quality checks | 5 automated validations |
| Aggregation tables | 3 (daily summary, portfolio, ranking) |
| Alert system | SMTP email on any task failure |
| Upsert strategy | ON CONFLICT DO UPDATE (idempotent) |

---

## Assets Monitored

| Ticker | Asset | Exchange |
|--------|-------|----------|
| CRPT11.SA | Hashdex Crypto ETF | B3 |
| BOTZ | Global X Robotics & AI ETF | NYSE |
| PETR4.SA | Petrobras | B3 |
| VALE3.SA | Vale | B3 |
| ITUB4.SA | Itau Unibanco | B3 |
| AAPL | Apple | NASDAQ |
| NVDA | NVIDIA | NASDAQ |
| SPY | S&P 500 ETF | NYSE |

---

## Data Quality Checks

| Check | Rule | Behavior |
|-------|------|----------|
| Row count | >= 6 tickers per run | Hard fail |
| Null prices | <= 5% null close values | Hard fail |
| Negative prices | Zero tolerance | Hard fail |
| Volume anomaly | Zero volume on weekdays | Warning only |
| Date freshness | Data no older than 5 days | Hard fail |

Quality checks run in parallel for performance. If any hard-fail check fails, DAG 3 (aggregations) does not execute, protecting downstream tables from corrupted data.

---

## Business Metrics Computed

**Daily Summary:** best and worst performing asset per day, total market volume, average return, count of positive vs negative tickers.

**Portfolio Performance:** average daily return across all assets, average volatility, most and least volatile tickers, simplified Sharpe ratio proxy (return per unit of risk).

**Volatility Ranking:** all 8 assets ranked by risk-adjusted return, classified as low_risk (< 1%), medium_risk (1-3%), or high_risk (> 3%) based on 30-day rolling volatility.

---

## Project Structure

```
financial-etl-pipeline-airflow/
├── dags/
│   ├── financial_etl.py              DAG 1: ETL pipeline with TaskFlow API
│   ├── financial_quality_checks.py   DAG 2: data validation checks
│   └── financial_aggregations.py     DAG 3: business metric aggregations
├── logs/                             Airflow task execution logs
├── plugins/                          Custom Airflow plugins
├── data/
│   └── DOWNLOAD_HERE.txt             Data source instructions
├── Dockerfile                        Custom Airflow image with dependencies
├── docker-compose.yml                Multi-service Docker environment
├── .env.example                      Environment variable template
├── .gitignore
├── LICENSE
└── README.md
```

---

## Tech Stack

| Tool | Role |
|------|------|
| Apache Airflow 2.9.3 | Pipeline orchestration (TaskFlow API) |
| Docker + Docker Compose | Container isolation and service management |
| PostgreSQL 15 | Metadata store (Airflow) + data warehouse |
| yfinance 1.4.1 | Yahoo Finance market data extraction |
| pandas | In-memory data transformation |
| psycopg2 | PostgreSQL Python adapter |
| Gmail SMTP | Email alerting on task failures |

---

## Reproducing This Project

### Requirements

- Docker Desktop (Windows/Mac) or Docker Engine (Linux)
- Git
- Gmail account with App Password (for alerts)

### Setup

```bash
# 1. Clone the repository
git clone https://github.com/Lucas-Coutinhob/financial-etl-pipeline-airflow
cd financial-etl-pipeline-airflow

# 2. Create the .env file
cp .env.example .env
# Edit .env: set FERNET_KEY, SMTP credentials, and database passwords

# 3. Initialize Airflow metadata database
docker compose up airflow-init

# 4. Start all services
docker compose up -d

# 5. Access Airflow UI
# Open http://localhost:8080 (admin / admin)

# 6. Activate all 3 DAGs and trigger financial_etl_daily
# The chain runs automatically: ETL -> Quality Checks -> Aggregations
```

### Generating a Fernet Key

```bash
docker exec --user airflow airflow-webserver python -c \
  "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### Checking Loaded Data

```bash
docker exec -it postgres-dw psql -U lucas -d financial_dw -c \
  "SELECT 'stock_prices' as tbl, COUNT(*) FROM stock_prices
   UNION ALL SELECT 'daily_summary', COUNT(*) FROM daily_summary
   UNION ALL SELECT 'portfolio_performance', COUNT(*) FROM portfolio_performance
   UNION ALL SELECT 'volatility_ranking', COUNT(*) FROM volatility_ranking;"
```

---

## Design Decisions

**Multi-DAG orchestration over monolithic DAG** - Three separate DAGs (ETL, Quality, Aggregation) instead of one large DAG. Each DAG has a single responsibility, can be triggered and debugged independently, and teams in production can own different DAGs without interfering with each other.

**TriggerDagRunOperator with wait_for_completion=False** - DAG 1 triggers DAG 2 but does not block waiting for it. This prevents a slow downstream DAG from holding resources in the upstream DAG. Each DAG marks success independently.

**Quality checks as a gate before aggregations** - If any hard-fail quality check fails, the aggregation DAG never runs. This prevents corrupted or incomplete data from flowing into business metrics tables.

**Parallel quality checks** - All 5 data quality checks run simultaneously since they query the database independently. This is the fan-out/fan-in pattern: spread work across parallel tasks, then converge results into a summary.

**SMTP email alerts with dual mechanism** - Both Airflow's native email_on_failure and a custom on_failure_callback send alerts. The native email is the safety net; the custom callback provides richer context (DAG name, task name, error details, log URL).

**Upsert strategy across all tables** - Every INSERT uses ON CONFLICT DO UPDATE, making all DAGs idempotent. Re-running any DAG for the same date updates records rather than duplicating them.

**SQL-first aggregations** - Aggregation queries run inside PostgreSQL via hook.run(), not in pandas. This is push-down computation: processing happens where the data lives, avoiding unnecessary data transfer between the database and Python.

**Sharpe proxy transparency** - The portfolio_performance table calculates return-per-unit-of-risk, explicitly documented as NOT a real Sharpe ratio (which requires the risk-free rate). Documenting metric limitations is as important as computing them.

---

## Author

**Lucas Coutinho Boros**
Data Science student at IESB | ETL/BI Intern at Plano Consultoria

- GitHub: [github.com/Lucas-Coutinhob](https://github.com/Lucas-Coutinhob)
- LinkedIn: [linkedin.com/www.linkedin.com/in/datalucasboros](https://linkedin.com/in/datalucasboros)

---

## License

MIT License - see [LICENSE](LICENSE) for details.
