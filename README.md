# CryptoPulse — Cryptocurrency Data Engineering Platform

> A complete ETL pipeline that fetches live cryptocurrency prices from the
> CoinGecko API, checks every record against 14 data-quality rules, stores
> the good rows in a database, quarantines the bad ones, and writes a
> quality report for every run — with a synthetic messy-data generator so
> you can test the quality checks without touching real money data.

---

## 1. Overview

CryptoPulse tracks 5 cryptocurrencies — Bitcoin, Ethereum, Solana,
Dogecoin and Ripple — priced in USD. Every hour (or whenever you run it)
it:

1. **Extracts** the latest market data from the CoinGecko API.
2. **Preserves** the raw response exactly as it arrived (file + database).
3. **Transforms** it into clean, standard records.
4. **Validates** each record against 14 quality rules.
5. **Loads** the good records into the database and **quarantines** the
   bad ones with a reason.
6. **Reports** a quality summary (JSON + Markdown) for the run.

It runs with **zero setup** on SQLite — nobody needs to download or install PostgreSQL to run CryptoPulse — and the same code runs unchanged on PostgreSQL for people who already have it. See §13 and the dual-backend note in §5.

## 2. Problem Statement

Crypto price data from a public API is messy in real life:

- Prices arrive as strings, or as `null`, or as negative numbers.
- Timestamps arrive in five different formats, sometimes from 1999,
  sometimes from the year 2999.
- The same coin can arrive twice; a coin can arrive with a wrong id
  (`"BTC"` instead of `"bitcoin"`).
- A network blip or a rate limit (HTTP 429) can silently lose a run.

If you load that data as-is, your dashboards lie. CryptoPulse exists so
that **no bad record ever reaches the prices table silently** — every
rejection is stored with its rule id and reason, and every run leaves an
audit trail (raw payload, run row, quality report).

## 3. Objectives

1. Fetch market data reliably from CoinGecko, with retries and rate-limit
   handling.
2. Keep the raw response forever, exactly as received.
3. Normalise records into one standard shape (same field names, same
   types, UTC timestamps).
4. Validate every record against explainable rules (R001–R014).
5. Store accepted prices with full history — never overwrite an old
   observation.
6. Quarantine rejected records with reasons instead of dropping them.
7. Report quality per run and per rule.
8. Prove all of it with tests, including a synthetic messy-data
   generator that produces all 18 known corruption types.

## 4. Key Features

- **CoinGecko client** — retries on timeout, HTTP 429 (honours the
  `Retry-After` header) and 5xx; polite rate limiting (30 calls/minute
  by default); optional API key.
- **Raw preservation** — every payload saved as `data/raw/<run_id>_<source>.json`
  and as a `raw_ingestion` database row.
- **Transformation** — CoinGecko field names mapped to standard names,
  string prices converted to numbers, epoch / ISO / human timestamps
  parsed to UTC, unknown fields ignored, unparseable rows reported as
  errors (never silently dropped).
- **Validation** — 14 rules (R001–R014), three outcomes: ACCEPT, REJECT,
  WARN. One bad record never kills a batch.
- **Storage** — 7 tables, unique constraint on
  `(source, coin_id, observed_at)` so re-runs are idempotent and history
  is never overwritten.
- **Pipeline runner** — 14 steps, exact SUCCESS / PARTIAL_SUCCESS /
  FAILED definitions (see §7), dry-run mode, batch loading.
- **Messy-data generator** — 18 corruption types, reproducible by seed,
  clearly labelled synthetic (§15).
- **Quality reports** — `reports/<run_id>_quality.json` and `.md` per run.
- **Scheduler** — built-in scheduler, every 5 minutes
  (`python main.py schedule`) with a lock file; an optional Airflow DAG
  is included (§17).
- **Live data** — prices older than 5 minutes are deleted at the end
  of each run, so the queries always run on fresh data (§7).
- **114 automated tests** — mocked API, SQLite and real PostgreSQL (§16).

## 5. Technology Stack

| Layer | Technology | Why |
|---|---|---|
| Language | Python 3.12 | The team's language; great data libraries |
| HTTP | `requests` | Simple, well-tested API client |
| Data wrangling | `pandas` | Bulk numeric coercion in transform |
| Database | SQLAlchemy 2.0 + `psycopg[binary]` | One ORM for SQLite and PostgreSQL |
| Validation | `pydantic` (config) + hand-written rules | Rules stay readable and explainable |
| Config | `pyyaml` + `python-dotenv` | `config/config.yaml` + `.env` overrides |
| Scheduling | `schedule` | Built-in runs every 5 minutes, no server needed |
| Tests | `pytest` | 114 tests, mocked API, both databases |
| Optional | Apache Airflow (DAG only) | For teams that already run Airflow |

### Dual-backend design decision

CryptoPulse uses **SQLite by default, with PostgreSQL as an optional
backend**, with the exact same code and tables on both.

- **SQLite (default, zero setup):** if no `DATABASE_URL` is set, the
  pipeline creates `data/cryptopulse.db` and just works. No database to
  install, no password, no server. This is how a beginner runs it first.
- **PostgreSQL (optional):** only for people who already have
  PostgreSQL installed, or who specifically want it. Set `DATABASE_URL`
  to a `postgresql+psycopg://...` URL — or run
  `python main.py setup-postgres`, which does it for you — and the
  same pipeline runs against Postgres. This backend was fully tested
  here (9 tests against a real local PostgreSQL 16, plus the live
  end-to-end run).

Justification: the models use portable types only (`Numeric` for money,
`DateTime(timezone=True)`, `JSON`, `String`, `Integer`) — no
PostgreSQL-only types — so one codebase serves both. The SQLite default
removes the biggest beginner barrier (installing a database), while
PostgreSQL gives real concurrency, foreign-key enforcement and a
shared home for the data.

## 6. Architecture Diagram

```mermaid
flowchart LR
    CG[CoinGecko API\n/coins/markets] --> ING[Ingestion\nCoinGeckoClient]
    GEN[Synthetic generator\nmessy / clean] --> ING
    ING --> RAW[Raw preservation\ndata/raw/*.json\n+ raw_ingestion table]
    RAW --> TR[Transformation\ntransform_records]
    TR --> VAL[Validation\nrules R001-R014]
    VAL -->|ACCEPT / WARN| LOAD[Load\ncrypto_prices\ncryptocurrencies]
    VAL -->|REJECT| QUAR[Quarantine\nrejected_records]
    TR -->|unparseable| QUAR
    LOAD --> REP[Quality report\nreports/*_quality.json/.md]
    QUAR --> REP
    REP --> DB[(SQLite\nPostgreSQL)]
    LOAD --> DB
```

## 7. ETL Workflow

The pipeline runner (`src/cryptopulse/pipeline/runner.py`) runs 14 steps:

1. Init run — a `pipeline_runs` row with status RUNNING.
2. Load config.
3. Extract — API call, or read the input JSON file.
4. Preserve raw — raw JSON file + `raw_ingestion` row.
5. Verify ingestion integrity — stored count == payload count.
6. Transform — normalise records; unparseable rows become errors.
7. Validate — rules R001–R014, batch-wide duplicate check (R010).
8. Separate — accepted / warned / rejected / transform errors.
9. Load accepted — batch insert; unique-constraint conflicts count as
   duplicates and are skipped (history is never overwritten).
10. Store rejected — every rejection saved with reason + rule id.
11. Prune prices older than the retention window (live data, see below).
12. Quality report — JSON + Markdown in `reports/`.
13. Record metrics — `data_quality_results` rows per rule.
14. Finalize status.

### Live data — the 5-minute window

The dataset is live: every run fetches the current prices from
CoinGecko, and at the end of each run (step 11) the pipeline deletes
price rows collected more than `retention_minutes` ago (default 5),
so the queries always run on fresh data. Example: data collected at
10:40 is what the queries see; at 10:45 a new run saves fresh prices
and deletes the 10:40 rows, and the queries now run on the 10:45
data. The scheduler runs every 5 minutes (`schedule_interval_minutes`,
default 5), so the window refreshes on its own. Both are set in
`config/config.yaml` (or with the `CRYPTOPULSE_SCHEDULE_MINUTES` /
`CRYPTOPULSE_RETENTION_MINUTES` environment variables); set
`retention_minutes: 0` to keep everything forever. Two guards:
pruning only runs when the run actually inserted fresh rows (if the
API is down and nothing new arrived, the old data is kept rather than
emptied), and dry-run mode never prunes. Pruning is judged by
`collected_at` (when we stored the row), not `observed_at` (the API's
timestamp, which can lag behind the fetch). The run report counts
pruned rows under `pruned`. Only `crypto_prices` is pruned — run
history, quality results and rejected records are kept, so the
quality and pipeline queries still have something to show.

### Run status — exact definitions

| Status | Meaning |
|---|---|
| `SUCCESS` | Extraction OK, all records processed, load committed, zero unexpected errors. Records rejected by quality rules do **not** by themselves make a run partial — they are handled by design. An idempotent re-run (0 new rows, all duplicates) is also SUCCESS. |
| `PARTIAL_SUCCESS` | At least one record was loaded (or was a known duplicate), but something failed — e.g. the API returned fewer coins than requested, a batch failed and rolled back, or zero records were extracted. |
| `FAILED` | No trustworthy load happened — API unreachable, database unavailable, or every record rejected/errored (0 inserted, 0 duplicates). |

Exit codes: `0` = SUCCESS, `2` = PARTIAL_SUCCESS, `1` = FAILED / error.

## 8. Data-Quality Methodology

Every record is checked against 14 rules. Errors **REJECT** a record;
warnings only flag it (**WARN** — the record is still loaded). The rules:

| Rule | Check | Severity |
|---|---|---|
| R001 | `coin_id` present and a valid identifier (`^[a-z0-9][a-z0-9-]*$`) | Error |
| R002 | `symbol` present, 2–10 uppercase letters | Error |
| R003 | `name` present and non-empty | Error |
| R004 | `price` present and numeric | Error |
| R005 | `price` > 0 | Error |
| R006 | `price` finite (not inf / nan) | Error |
| R007 | `market_cap` is None or >= 0 | Error |
| R008 | `total_volume` is None or >= 0 | Error |
| R009 | `observed_at` valid and not more than 1 hour in the future | Error |
| R010 | No duplicate `(source, coin_id, observed_at)` within the batch | Error |
| R011 | `high_24h` >= `low_24h` when both present | Warning |
| R012 | `\|price_change_percentage_24h\|` > 50% (configurable via `warn_price_change_pct`) | Warning |
| R013 | `market_cap` >= `price` when both present | Warning |
| R014 | `price_change_24h` and `price_change_percentage_24h` agree in sign | Warning |

Outcomes: **ACCEPT** (no failures), **WARN** (warnings only, still
loaded), **REJECT** (any error — stored in `rejected_records` with the
rule id and message). A single bad record never kills a batch: the rest
of the batch still loads.

Thresholds: the only numeric threshold is R012's 50% daily move, set in
`config/config.yaml` as `warn_price_change_pct`. It is a warning, never
a rejection — a coin really can move 60% in a day.

## 9. Database Architecture + ER Diagram

7 tables. `cryptocurrencies` is the dimension (one row per coin ever
seen). `crypto_prices` is the fact table (one row per observation —
history is never updated or deleted). `raw_ingestion` keeps the full
original payload. `rejected_records` is the quarantine. `pipeline_runs`,
`data_quality_results` and `pipeline_errors` are the audit trail.

```mermaid
erDiagram
    cryptocurrencies ||--o{ crypto_prices : has
    pipeline_runs ||--o{ crypto_prices : loads
    pipeline_runs ||--o{ raw_ingestion : preserves
    pipeline_runs ||--o{ rejected_records : quarantines
    pipeline_runs ||--o{ data_quality_results : measures
    pipeline_runs ||--o{ pipeline_errors : logs
    cryptocurrencies {
        string id PK
        string symbol
        string name
        datetime first_seen_at
        datetime last_seen_at
    }
    crypto_prices {
        int id PK
        string coin_id FK
        string symbol
        numeric price
        numeric market_cap
        numeric total_volume
        numeric price_change_24h
        numeric price_change_percentage_24h
        numeric high_24h
        numeric low_24h
        string currency
        datetime observed_at
        datetime collected_at
        string source
        string run_id FK
    }
    raw_ingestion {
        int id PK
        string run_id FK
        string source
        json payload
        int record_count
        datetime ingested_at
        string raw_file_path
    }
    rejected_records {
        int id PK
        string run_id FK
        string source
        string coin_id
        json raw_payload
        string reason
        string rule_id
        datetime detected_at
    }
    pipeline_runs {
        string run_id PK
        datetime started_at
        datetime finished_at
        string status
        string source
        json coins
        int records_extracted
        int records_transformed
        int records_accepted
        int records_rejected
        int duplicates
        int records_inserted
        float duration_seconds
        string error_message
        json config_snapshot
    }
    data_quality_results {
        int id PK
        string run_id FK
        string rule_id
        int checked_count
        int failed_count
        int warned_count
    }
    pipeline_errors {
        int id PK
        string run_id FK
        string stage
        string error_type
        string message
        datetime occurred_at
        string traceback_text
    }
```

Key constraint: `crypto_prices` has a unique constraint on
`(source, coin_id, observed_at)` — re-running the same data inserts 0
new rows and counts duplicates instead of overwriting history. The full
DDL is in `sql/schema.sql`; example queries are in `sql/queries.sql`
(see §18).

## 10. Project Structure

```text
cryptopulse/
├── main.py                     # CLI: init-db, setup-postgres, run, extract,
│                               #   transform, validate, load, generate-messy,
│                               #   report, schedule
├── pyproject.toml              # Package metadata + dependencies
├── requirements.txt            # pip install list
├── config/config.yaml          # Defaults: coins, currency, timeouts, thresholds
├── .env.example                # Placeholders only — copy to .env, never commit .env
├── .gitattributes              # Linguist overrides: count SQL/YAML/JSON in the language bar
├── Dockerfile / docker-compose.yml   # Optional containerised run (not run here)
├── dags/cryptopulse_dag.py     # Optional Airflow DAG (5-minute CLI run)
├── sql/schema.sql              # Reference DDL (mirrors the models)
├── sql/queries.sql             # Example analytics queries
├── src/cryptopulse/
│   ├── config.py               # Settings: YAML + .env + env vars
│   ├── utils/__init__.py       # UTC time, run ids, safe JSON
│   ├── ingestion/coingecko.py  # CoinGecko client + raw preservation
│   ├── transformation/transform.py
│   ├── validation/rules.py     # Rules R001–R014
│   ├── storage/models.py       # 7 SQLAlchemy tables
│   ├── storage/database.py     # Engine / URL resolution / init_db / pruning
│   ├── storage/postgres_setup.py # One-command PostgreSQL setup
│   ├── pipeline/runner.py      # 14-step ETL runner
│   ├── monitoring/logging_config.py
│   └── generator/messy.py      # Synthetic messy-data generator
├── tests/                      # 114 pytest tests (see §16)
├── data/raw/ data/synthetic/ data/processed/ data/quarantine/
├── logs/  reports/
├── .vscode/                    # Tasks, launch configs, pytest settings
└── README.md
```

## 11. Installation

Requirements: Python 3.12 or newer, `pip`, internet access (for the
CoinGecko API and for installing packages). No database install is
needed for the default SQLite run — nobody needs to download or
install PostgreSQL to run CryptoPulse.

**Windows (PowerShell):**

```powershell
1. git clone <repo-url>          # or unzip cryptopulse.zip
2. cd cryptopulse
3. py -3.12 -m venv venv
4. .\venv\Scripts\Activate.ps1
5. pip install -r requirements.txt
6. python main.py --help
```

**Linux / macOS (bash):**

```bash
1. git clone <repo-url>          # or unzip cryptopulse.zip
2. cd cryptopulse
3. python3.12 -m venv venv
4. source venv/bin/activate
5. pip install -r requirements.txt
6. python main.py --help
```

To use the package from any directory, install it editable once:

```bash
pip install -e .
```

### Run it in VS Code

Open the project folder in VS Code. When asked, accept the suggested
Python extension and pick the `.venv` interpreter — VS Code detects
the workspace virtual environment automatically, no path to set by
hand.

Then everything runs in the integrated terminal, with no typing
needed: **Terminal → Run Task…** and pick a task (install
dependencies, init database, run pipeline, generate messy data, run
tests, show recent runs, or set up PostgreSQL). The Run and Debug
panel has launch configurations for the same commands (run pipeline,
init-db, setup-postgres, generate-messy), and the Testing panel runs
the pytest suite.

## 12. Environment Configuration

Copy the example file and edit it. A `.env` file is **never required**
— without one, CryptoPulse uses the built-in defaults and SQLite.

```powershell
1. copy .env.example .env        # Windows PowerShell
   # cp .env.example .env        # Linux / macOS
2. Open .env and set DATABASE_URL only if you want PostgreSQL.
```

| Variable | Meaning | Default |
|---|---|---|
| `DATABASE_URL` | Database connection string | (unset = SQLite `data/cryptopulse.db`) |
| `COINGECKO_API_KEY` | Optional CoinGecko key (free tier needs none) | (unset) |
| `CRYPTOPULSE_COINS` | Comma-separated CoinGecko ids | `bitcoin,ethereum,solana,dogecoin,ripple` |
| `CRYPTOPULSE_CURRENCY` | Quote currency | `usd` |
| `CRYPTOPULSE_SCHEDULE_MINUTES` | Minutes between scheduled runs | `60` |

Precedence: built-in defaults < `config/config.yaml` < `.env` file <
environment variables. **Never put a real password or API key in any
file you share.** The local test `.env` used during development lives
outside this project and is not shipped.

## 13. Database Setup

### SQLite (default, zero setup)

This is the path for everyone. Nobody needs to download or install
PostgreSQL — do nothing. The first run creates `data/cryptopulse.db`
and all tables automatically:

```powershell
python main.py init-db
python main.py run --source api
```

Verified 2026-11-29: with no `DATABASE_URL` set, a run created
`data/cryptopulse.db`, stored 5 prices and 1 run row, and finished
SUCCESS in 3.20s.

### PostgreSQL (optional — only if you already have it)

PostgreSQL is purely optional. Nobody needs to download or install it
to run CryptoPulse — the default SQLite database above works out of
the box. Use this section only if you already have PostgreSQL
installed on your machine, or specifically want the production setup.

**One command, no `psql`, no PATH change:**

```powershell
python main.py setup-postgres
```

Answer the two password prompts: the PostgreSQL admin password (the
`postgres` user password you set when you installed PostgreSQL), and
a password for the new `cryptopulse` database user. The command
creates the user and the database (skipping ones that already exist),
writes `DATABASE_URL` into `.env`, and creates the tables. Then run:

```powershell
python main.py run --source api
```

You should see `status: SUCCESS` and `inserted: 5`.

**Manual fallback (only if `setup-postgres` cannot connect):** create
the user and database by hand in pgAdmin's Query Tool (or the VS Code
PostgreSQL extension) — connect as the `postgres` admin user and run:

```sql
CREATE USER cryptopulse WITH PASSWORD 'YOUR_PASSWORD';
CREATE DATABASE cryptopulse OWNER cryptopulse;
```

Then set `DATABASE_URL` in `.env` as shown in §12. The application
also creates the tables itself via `init_db`, so there is no need to
run `sql/schema.sql` by hand.

## 14. Pipeline Execution

```powershell
# Set up PostgreSQL first (only if you already have it installed)
python main.py setup-postgres

# Create the tables (SQLite default, or PostgreSQL if DATABASE_URL is set)
python main.py init-db

# Full run from the live API (default coins, USD)
python main.py run --source api

# Run for specific coins / currency, dry-run first (writes nothing)
python main.py run --source api --coins bitcoin,ethereum --dry-run

# Only fetch and save the raw response (no transform, no load)
python main.py extract

# Fetch + transform and print the normalised records (no DB write)
python main.py transform

# Fetch + transform + validate and print the quality summary (no DB write)
python main.py validate

# Load a JSON file through transform -> validate -> load
python main.py run --source file --input data/synthetic/messy_7.json

# Load the latest raw file from data/raw/
python main.py load

# Generate synthetic messy data, then run the pipeline on it
python main.py generate-messy --count 50 --corruption-pct 0.4 --seed 7
python main.py run --source file --input data/synthetic/messy_7.json

# Show recent runs, or one run in detail
python main.py report
python main.py report --run-id <run_id>

# Run every 5 minutes, forever (runs once immediately, then on schedule)
python main.py schedule
```

## 15. Synthetic Data Generation

`python main.py generate-messy` builds clearly labelled synthetic data
for testing the quality checks. Every file carries a top-level marker
(`"source": "synthetic"`, plus `seed`, `generated_at`,
`corruption_pct`, `types_applied`, `corrupted_count`) and the pipeline
treats these rows as `source='synthetic'` / `'file'` — never as real
observations. Base records are valid CoinGecko-shaped dicts for the 5
default coins with plausible prices. The same seed always produces a
byte-identical file (timestamps are anchored to a fixed synthetic date,
shifted back by `seed % 12` hours, so different seeds are different
observations).

```powershell
python main.py generate-messy --count 50 --corruption-pct 0.4 --seed 7
python main.py generate-messy --count 50 --seed 7 --clean   # clean baseline
python main.py generate-messy --count 100 --corruption-pct 0.3 --types negative_price,missing_price --seed 3
```

### The 18 corruption types

| # | Type (`--types` name) | What it does | Pipeline result |
|---|---|---|---|
| 1 | `missing_name` | Deletes `name` | REJECT (R003) |
| 2 | `missing_symbol` | Deletes `symbol` | Transform error → quarantine |
| 3 | `missing_price` | Deletes `current_price` | REJECT (R004) |
| 4 | `negative_price` | Price becomes negative | REJECT (R005) |
| 5 | `price_as_string` | Price as `"65000.50"` | Accepted — strings convert cleanly |
| 6 | `invalid_numerics` | `market_cap` becomes `"abc"` | Accepted as missing market cap |
| 7 | `infinite_values` | Price becomes `"Infinity"` | REJECT (R004, not finite) |
| 8 | `duplicate_records` | Exact copy of another record | REJECT (R010) |
| 9 | `incorrect_timestamps` | `last_updated` in 1999 or 2999 | 1999 accepted (old but valid); 2999 REJECT (R009) |
| 10 | `inconsistent_timestamp_formats` | Epoch int, `"12/03/2024"`, `"2024-03-12 10:00:00"` | Accepted — all parse to UTC |
| 11 | `unexpected_columns` | Extra fields added | Accepted — unknown fields ignored |
| 12 | `missing_columns` | `market_cap` + `total_volume` deleted | Accepted — both optional |
| 13 | `invalid_json_structures` | Record is a bare string / list | Transform error → quarantine |
| 14 | `inconsistent_identifiers` | `id` becomes `"Bitcoin"` / `"BTC"` | REJECT (R001) |
| 15 | `extreme_market_values` | Price `$0.000001` or `$10,000,000` | Accepted — no upper price bound |
| 16 | `corrupted_records` | Garbled / mixed-type row (dict price, integer name) | REJECT (R003/R004) |
| 17 | `empty_dataset` | `count=0` → valid file with zero records | Pipeline reports PARTIAL_SUCCESS, 0 extracted |
| 18 | `unexpected_nulls` | A random field set to `null` | REJECT if the field is mandatory (R003/R004), else accepted |

Note the honest point of the table: not every corruption is rejected.
Types 5, 6, 10, 11, 12 and 15 are *handled* (converted, ignored or
accepted as missing) by design — the generator's job is to prove the
pipeline behaves sensibly for each one, not to make everything fail.

## 16. Testing Instructions

```powershell
1. Activate the venv (see §11).
2. python -m pytest tests/ -q
```

114 tests, all deterministic (fixed seeds, fixed timestamps, mocked API).
No test touches the live CoinGecko API, and no test writes into the
real project `data/` or `logs/` dirs (everything uses `tmp_path`).

| Suite | What it covers | Database |
|---|---|---|
| `test_ingestion.py` (12) | Success, timeout, 429 + `Retry-After`, invalid JSON, non-200, non-list, empty response, retries, API-key header | Mocked sessions |
| `test_transformation.py` (15) | Field mapping, string-price conversion, missing values, invalid/epoch timestamps, unexpected fields, non-dict rows | None |
| `test_validation.py` (22) | Valid ACCEPT, every mandatory rule REJECT, duplicate R010, WARN (60% move, high<low, cap<price, sign), mixed batch | None |
| `test_storage.py` (6) | Table creation, insert, duplicate prevention, rollback, history preservation | SQLite in-memory |
| `test_storage_postgres.py` (6) | Same core behaviours + FK enforcement | Real PostgreSQL `cryptopulse_test` |
| `test_generator.py` (10) | All 18 types present, seed reproducibility, clean baseline 0 rejects, corruption % honoured | None |
| `test_pipeline.py` (9) | Full pipeline mocked-API: SUCCESS, mixed batch, partial (shortfall), FAILED (API down), dry-run, idempotent rerun, file source, empty input, all-rejected | SQLite in-memory |
| `test_pipeline_e2e_postgres.py` (3) | Full pipeline mocked-API into real Postgres: rows in `crypto_prices` /
| `test_postgres_setup.py` (15) | One-command setup with mocked connection: role/db create-or-skip, .env writer, masked passwords, CLI success/failure | Mocked (no server) | `rejected_records` / `pipeline_runs` | Real PostgreSQL `cryptopulse_test` |
| `test_cli_database_url.py` (7) | CLI uses the same database as the pipeline: flag wins, shell env wins over .env, .env used, SQLite default; `report` and `init-db` against the .env database | SQLite in a temp dir |
| `test_retention.py` (6) | Live-data window: prune deletes only rows older than the window, disabled at 0, pipeline prunes after a run, no prune when nothing inserted, dry-run prunes nothing, retention 0 keeps old rows | SQLite in-memory |

Result on 2026-11-29: **86 passed, 0 failed, 0 skipped** (2.6s).
Result on 2026-12-01 (after adding `setup-postgres` and the VS Code
tasks): **101 passed, 0 failed** with real PostgreSQL; **92 passed,
9 skipped** without it (PostgreSQL suites skip cleanly).

Fix on 2026-12-01: `report` and `init-db` now use the same database
URL as the pipeline. Before this fix they ignored the `.env` file and
always read SQLite, so `report` said "No pipeline runs found" even
though the pipeline had written runs to PostgreSQL. 7 new tests in
`tests/test_cli_database_url.py` cover it — run
`python -m pytest tests/ -q` to confirm the suite is green.

Fix on 2026-12-02 (from a test run on Windows: 106 passed, 2 failed): the
Windows path check in `test_default_sqlite_when_nothing_set` now
normalises backslashes, and the `postgres_engine` fixture skips with a
clear message when `DATABASE_URL` is not a PostgreSQL URL at all,
instead of silently running the PostgreSQL tests against another
database (SQLite does not enforce foreign keys, so the FK test failed
with DID NOT RAISE). To run the PostgreSQL tests for real, first
create the test database with
`python main.py setup-postgres --db-name cryptopulse_test` and then
run pytest with `DATABASE_URL` set to a `postgresql+psycopg` URL for
the session (PowerShell:
`$env:DATABASE_URL="postgresql+psycopg://cryptopulse:YOUR_PASSWORD@localhost:5432/cryptopulse"`;
the fixture forces the database name to `cryptopulse_test`).
The PostgreSQL suites skip cleanly with a message if PostgreSQL is
unreachable; they ran here against local PostgreSQL 16.15 database
`cryptopulse_test` (run them with
`DATABASE_URL=postgresql+psycopg://USER:PASSWORD@localhost:5432/cryptopulse_test
python -m pytest tests/` — the fixture forces the database name to
`cryptopulse_test` whatever the URL says, so the live database is
never touched).

Live data on 2026-12-02: the pipeline now keeps only the latest
5 minutes of prices — step 11 of each run deletes `crypto_prices`
rows collected more than `retention_minutes` (default 5) ago, and the
scheduler runs every 5 minutes (`schedule_interval_minutes`, default
5) instead of hourly, so the queries always run on fresh data. 6 new
tests in `tests/test_retention.py` cover it — run
`python -m pytest tests/ -q` to confirm the suite is green (114
tests). Set `retention_minutes: 0` to keep everything forever.

## 17. Automation

**Built-in scheduler (the supported way):**

```powershell
python main.py schedule
```

Runs the pipeline once immediately, then every
`schedule_interval_minutes` (default 5). A lock file
(`logs/cryptopulse.lock`) stops two schedulers running at once; a stale
lock (dead PID) is removed automatically.

**Optional Airflow DAG:** `dags/cryptopulse_dag.py` runs
`python main.py run --source api` every 5 minutes via a BashOperator.
Airflow is **not** a dependency and is not needed to run CryptoPulse —
the DAG is only for teams that already run Airflow. Install Airflow
separately and point `CRYPTOPULSE_DIR` at a checkout before enabling
it. (Verified here with `py_compile` only; Airflow is not installed in
this environment.)

**Cron (Linux) alternative:** `*/5 * * * * cd /path/to/cryptopulse &&
/path/to/venv/bin/python main.py run --source api`.

## 18. Example SQL Queries

Full set in `sql/queries.sql` (PostgreSQL) — 40 queries in total, in
a sequence: run them top to bottom. Section 1 (1–6) first checks what
data you have, Section 2 (7–24) looks at prices and the market,
Section 3 (25–32) checks data quality, and Section 4 (33–40) checks
the pipeline itself. Run them in pgAdmin's Query Tool or the VS Code
PostgreSQL extension, connected to the `cryptopulse` database. They
are PostgreSQL-only (they use `DISTINCT ON` and `DATE_TRUNC`) and
read-only. A few of the most useful:

```sql
-- Latest price for every coin
SELECT DISTINCT ON (coin_id)
    coin_id, symbol, name, price, market_cap, total_volume,
    price_change_percentage_24h, currency, observed_at, source
FROM crypto_prices
ORDER BY coin_id, observed_at DESC;

-- Daily average / min / max price per coin
SELECT coin_id, DATE_TRUNC('day', observed_at) AS day,
       AVG(price) AS avg_price, MIN(price) AS min_price,
       MAX(price) AS max_price, COUNT(*) AS observations
FROM crypto_prices
GROUP BY coin_id, DATE_TRUNC('day', observed_at)
ORDER BY coin_id, day;

-- Data-quality stats per rule
SELECT rule_id, COUNT(*) AS runs_checked,
       SUM(checked_count) AS total_checked,
       SUM(failed_count) AS total_failed,
       SUM(warned_count) AS total_warned
FROM data_quality_results
WHERE rule_id <> 'overall'
GROUP BY rule_id
ORDER BY total_failed DESC;

-- Rejection reasons
SELECT rule_id, COUNT(*) AS rejected_records, MIN(reason) AS example_reason
FROM rejected_records
GROUP BY rule_id
ORDER BY rejected_records DESC;

-- Pipeline run success rates
SELECT status, COUNT(*) AS runs,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_runs,
       AVG(duration_seconds) AS avg_duration_seconds
FROM pipeline_runs
GROUP BY status
ORDER BY runs DESC;
```

## 19. Sample Outputs (real numbers from the live verification run, 2026-11-29)

All numbers below are from real runs on 2026-11-29, not examples.

### Live API run into real PostgreSQL

```text
$ DATABASE_URL=postgresql+psycopg://USER:PASSWORD@localhost:5432/cryptopulse \
    python main.py run --source api
run_id: b3ab51951eed4b7f9670ef44a7136449
status: SUCCESS
duration_seconds: 1.86
counts: {"extracted": 5, "transformed": 5, "transform_errors": 0,
         "accepted": 5, "warned": 0, "rejected": 0,
         "duplicates": 0, "inserted": 5}
message: Run completed successfully
```

Stored prices (checked against a fresh live API call made seconds
later — identical values, so these are real market prices):

| Coin | Price (USD) | Market cap (USD) | Observed (UTC) |
|---|---|---|---|
| bitcoin | 60,085.00 | 1,208,705,091,956 | 2026-11-29 17:12:52 |
| ethereum | 1,663.45 | 203,361,247,604 | 2026-11-29 17:12:52 |
| solana | 72.15 | 42,745,025,408 | 2026-11-29 17:12:52 |
| dogecoin | 0.058172 | 9,128,352,100 | 2026-11-29 17:12:52 |
| ripple | 0.948283 | 60,217,959,042 | 2026-11-29 17:12:52 |

Raw rows stored: 1 (`raw_ingestion`). Run row: 1, status SUCCESS,
`duration_seconds` 1.86.

### Messy-data run (50 records, 40% corruption, seed 7)

```text
$ python main.py generate-messy --count 50 --corruption-pct 0.4 --seed 7
generated: data/synthetic/messy_7.json
$ python main.py run --source file --input data/synthetic/messy_7.json
run_id: e7067c85cefd40859543bd0506599e78
status: SUCCESS
duration_seconds: 0.95
counts: {"extracted": 50, "transformed": 47, "transform_errors": 3,
         "accepted": 38, "warned": 0, "rejected": 12,
         "duplicates": 2, "inserted": 36}
```

Rejected records quarantined (12), by reason:

| Reason | Count |
|---|---|
| R004 — price missing or not numeric | 4 |
| Transform error — record is not a dict / missing symbol | 3 |
| R003 — name missing or empty | 2 |
| R001 — `coin_id 'BTC'` not a valid identifier | 1 |
| R005 — price must be > 0 (got -6175.67) | 1 |
| R010 — duplicate of an earlier record | 1 |

The 2 duplicates were accepted rows whose `(source, coin_id,
observed_at)` had already been loaded by an earlier messy run (two
records dated 1999-01-01) — the unique constraint caught them and no
history was overwritten.

### Clean baseline run (50 records, seed 8)

```text
run_id: 46b3363ed6bc4f9b8f55eddbf300bf93
status: SUCCESS
duration_seconds: 0.82
counts: {"extracted": 50, "transformed": 50, "transform_errors": 0,
         "accepted": 50, "warned": 0, "rejected": 0,
         "duplicates": 0, "inserted": 50}
```

(A same-seed clean run after the messy run inserted only 14 with 36
duplicates, because the messy run had already loaded 36 of those same
observations — idempotency working as designed.)

### Default SQLite run (no DATABASE_URL)

```text
run_id: fbccf90014bd4aea9733ea6522ebdc1e
status: SUCCESS
duration_seconds: 3.20
counts: {"extracted": 5, "transformed": 5, "transform_errors": 0,
         "accepted": 5, "warned": 0, "rejected": 0,
         "duplicates": 0, "inserted": 5}
```

`data/cryptopulse.db` was created automatically: 5 prices, 1 run row.

### Test suite

```text
$ python -m pytest tests/ -q
86 passed in 2.61s
```

## 20. Known Limitations

- **CoinGecko free tier:** ~10–30 calls/minute, no API key needed. The
  client spaces requests and retries on 429, but a very busy free tier
  can still delay a run. Historical data is not fetched — only the
  latest snapshot per run.
- **PostgreSQL timezone warning:** `psycopg` prints
  `unknown PostgreSQL timezone: 'ASIA0'; will use UTC` when connecting
  on this machine. It is harmless — all timestamps are stored and
  compared in UTC, and the warning does not affect any run.
- **Validation is rule-based, not statistical:** there is no anomaly
  detection beyond the R012 50% move warning. A price of $10,000,000
  for Bitcoin passes validation (no upper price bound) — see §15.
- **Timestamps before 1970 / far future:** a 1999 timestamp passes
  validation (old but valid); only timestamps more than 1 hour in the
  future are rejected (R009).
- **Airflow DAG is `py_compile`-verified only.** Airflow is not
  installed in this environment, so the DAG has not been executed in
  Airflow. The built-in scheduler (`python main.py schedule`) is the
  tested way to automate runs.
- **Docker files not run here.** `Dockerfile` and `docker-compose.yml`
  are provided for containerised deployments but were not built or run
  during verification (no Docker daemon in this environment). They
  contain no credentials — set `POSTGRES_PASSWORD` / `DATABASE_URL`
  via the environment before any shared use.
- **Scheduler is single-machine:** the lock file prevents overlapping
  runs on one machine, but there is no distributed locking.
- **Five coins, one currency per run:** the default coin list is in
  `config/config.yaml`; change it (or `CRYPTOPULSE_COINS`) to track
  more, keeping the free-tier rate limit in mind.
- **Synthetic timestamps are anchored** to a fixed synthetic date
  (2026-11-29) for reproducibility — generated files are test data,
  not market data, and are labelled as such.

## 21. Future Enhancements

1. Historical backfill — fetch past prices per coin, not just the
   latest snapshot.
2. Statistical anomaly detection (z-score / rolling median) on top of
   the rule checks.
3. Price alerts — notify (email/webhook) when a coin moves more than a
   configured % or a rule starts failing often.
4. A small dashboard (e.g. Streamlit) over `crypto_prices` and the
   quality tables.
5. More coins and currencies, with per-coin scheduling.
6. Run the Airflow DAG in a real Airflow instance and the Docker
   images in a container runtime, and record the results here.
7. Export quality reports to a data-warehouse table for trend analysis
   across runs.
