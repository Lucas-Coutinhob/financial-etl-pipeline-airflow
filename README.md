# Financial ETL Pipeline with Apache Airflow

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9.3-017CEE?logo=apacheairflow)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql)
![yfinance](https://img.shields.io/badge/yfinance-1.4.1-brightgreen)
![License](https://img.shields.io/badge/License-MIT-green)

Automated daily ETL pipeline orchestrated by Apache Airflow, running inside Docker containers, extracting real stock price data from Yahoo Finance and loading it into a PostgreSQL data warehouse with calculated financial metrics.

---

## Business Context

Financial data pipelines are at the core of investment platforms, fintechs, and risk management systems. This project simulates a production-grade workflow where raw market data is automatically collected, enriched with derived metrics, and stored in a structured warehouse ready for analysis or downstream consumption.

The pipeline tracks 8 assets across B3 (Brazilian stock exchange) and US markets, covering equity, ETF, and crypto-index instruments.

---

## Architecture

```
Docker Compose Environment
├── airflow-webserver     UI at localhost:8080
├── airflow-scheduler     DAG reading and task triggering
├── postgres-airflow      Airflow internal metadata database
└── postgres-dw           Financial data warehouse (port 5433)

DAG: financial_etl_daily (weekdays at 23:00 UTC)
├── Task 1: create_table   Ensuring destination table exists
├── Task 2: extract        Fetching 35 days of price history via yfinance
├── Task 3: transform      Calculating daily return, MA7, MA30, volatility
└── Task 4: load           Upserting records into PostgreSQL
```

---

## Key Results

| Metric | Value |
|--------|-------|
| Assets tracked | 8 (B3 + NYSE + NASDAQ) |
| Records loaded | 192 rows (35-day window) |
| Pipeline duration | ~11 seconds end-to-end |
| Most volatile asset | NVDA (30d volatility: 4.78%) |
| NVDA avg daily return | +5.77% in the tracked period |
| Upsert strategy | ON CONFLICT DO UPDATE (idempotent) |

---

## Assets Monitored

| Ticker | Asset | Exchange |
|--------|-------|----------|
| CRPT11.SA | Hashdex Crypto ETF | B3 |
| BOTZ | Global X Robotics & AI ETF | NYSE |
| PETR4.SA | Petrobras | B3 |
| VALE3.SA | Vale | B3 |
| ITUB4.SA | Itaú Unibanco | B3 |
| AAPL | Apple | NASDAQ |
| NVDA | NVIDIA | NASDAQ |
| SPY | S&P 500 ETF | NYSE |

---

## Financial Metrics Calculated

- **daily_return** - percentage price change from previous close
- **ma_7** - 7-day simple moving average of closing price
- **ma_30** - 30-day simple moving average of closing price
- **volatility_30** - 30-day rolling standard deviation of daily returns

---

## Project Structure

```
financial-etl-pipeline-airflow/
├── dags/
│   └── financial_etl.py      DAG definition with TaskFlow API
├── logs/                     Airflow task execution logs
├── plugins/                  Custom Airflow plugins (empty)
├── data/
│   └── DOWNLOAD_HERE.txt     Data source instructions
├── Dockerfile                Custom Airflow image with dependencies
├── docker-compose.yml        Multi-service Docker environment
├── .env                      Environment variables (not committed)
├── .gitignore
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

---

## Reproducing This Project

### Requirements

- Docker Desktop (Windows/Mac) or Docker Engine (Linux)
- Git

### Setup

```bash
# 1. Clone the repository
git clone https://github.com/Lucas-Coutinhob/financial-etl-pipeline-airflow
cd financial-etl-pipeline-airflow

# 2. Create the .env file
cp .env.example .env
# Edit .env and set your own FERNET_KEY (see instructions inside)

# 3. Initialize Airflow metadata database
docker compose up airflow-init

# 4. Start all services
docker compose up -d

# 5. Access Airflow UI
# Open http://localhost:8080 (admin / admin)

# 6. Activate the DAG financial_etl_daily and trigger manually
```

### Generating a Fernet Key

```bash
docker exec --user airflow airflow-webserver python -c \
  "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### Checking Loaded Data

```bash
docker exec -it postgres-dw psql -U lucas -d financial_dw -c \
  "SELECT ticker, COUNT(*) as rows, MIN(date) as first_date, MAX(date) as last_date
   FROM stock_prices GROUP BY ticker ORDER BY ticker;"
```

---

## Design Decisions

**Persistent PostgreSQL over SQLite** - Airflow's default SQLite backend does not support concurrent task execution. PostgreSQL is required for any production-like setup with parallel workers.

**Two separate PostgreSQL instances** - Airflow's internal metadata and the financial data warehouse are intentionally isolated. Mixing them would couple infrastructure concerns.

**TaskFlow API over classic operators** - Airflow 2.x's `@task` decorator produces cleaner, more readable DAG code. XComs between tasks are handled implicitly, reducing boilerplate.

**Upsert instead of insert** - The `ON CONFLICT DO UPDATE` strategy makes the pipeline idempotent. Re-running for the same date range updates existing records rather than failing or duplicating.

**create_table as a DAG task** - Table initialization is part of the pipeline, not a manual prerequisite. This eliminates human setup steps and makes the pipeline self-contained after `docker compose up`.

**LocalExecutor for development** - CeleryExecutor and KubernetesExecutor add significant complexity without benefit at this scale. LocalExecutor is the correct choice for single-machine setups.

---

## Author

**Lucas Coutinho Boros**
Data Science student at IESB | ETL/BI Intern at Plano Consultoria

- GitHub: [github.com/Lucas-Coutinhob](https://github.com/Lucas-Coutinhob)
- LinkedIn: [linkedin.com/in/lucas-coutinho-boros](https://linkedin.com/in/lucas-coutinho-boros)

---

## License

MIT License - see [LICENSE](LICENSE) for details.
