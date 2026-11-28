# PostgreSQL to Snowflake Incremental ETL Pipeline

[![Python Tests](https://github.com/Anuj-Chawda/postgres-snowflake-incremental-etl/actions/workflows/pytest.yml/badge.svg)](https://github.com/Anuj-Chawda/postgres-snowflake-incremental-etl/actions/workflows/pytest.yml)

A Python ETL framework for synchronizing PostgreSQL tables to Snowflake with timestamp-based incremental extraction, schema validation, staging, and transaction-aware checkpoints. Built with Python, SQLAlchemy, Pandas, and the Snowflake Connector.

## How it works

```text
PostgreSQL --> incremental extraction --> Pandas transformation
           --> Snowflake staging --> transactional target update + checkpoint
```

1. Validate that selected tables have compatible columns and supported primary keys.
2. Read rows using the source `etl_update_dttm` high watermark; include the boundary timestamp to accommodate late arrivals with the same timestamp.
3. Transform timestamp columns and stage rows with Snowflake's `write_pandas()`; abort on load errors and check row counts.
4. Within one Snowflake transaction, delete matching target keys, insert staged rows, and update the checkpoint. Roll back the transaction if a step fails.
5. Report per-table outcomes and return a nonzero process status if any table fails. A disconnected PostgreSQL connection can be replaced before processing the next table.

## Features

- **Incremental synchronization:** Timestamp-based change selection and primary-key-based SCD Type 1-style replacement.
- **Transactional safety:** Target DELETE, INSERT, and successful checkpoint UPDATE share a transaction.
- **Load validation:** Abort-on-error staging, row-count checks, and verification that a checkpoint UPDATE affects one row.
- **Schema and key validation:** Compare source/target columns and reject tables with missing or composite primary keys rather than risk incorrect deletes.
- **Connection recovery:** Replace an invalidated PostgreSQL connection after a recognized disconnect.
- **Operational reporting:** Per-table success/failure summary and failure exit status for schedulers.
- **Testing:** pytest unit tests, opt-in manual database integration checks, and GitHub Actions CI.

## Project structure

```text
.github/workflows/pytest.yml   Automated unit tests
config/                        YAML configuration loader
connectors/                    PostgreSQL and Snowflake connections
loaders/table_loader.py        Incremental load and transaction logic
metadata/control_table.py      Watermarks and load status
pipeline/sync_pipeline.py      Validation and loading orchestration
validation/schema_validator.py Source/target schema checks
lib/                           Shared utilities
tests/test_*.py                 Unit tests
tests/manual_*.py               Optional live database checks
docs/INTEGRATION_TESTING.md     Integration test setup and evidence
delta_load.py                  ETL entry point
encryption.py                  Credential encryption helper
config.example.yaml           Configuration template
requirements*.txt             Runtime and development dependencies
```

## Getting started

**Prerequisites:** Python 3.11; access to PostgreSQL and Snowflake; target tables with compatible schemas; source tables with an `etl_update_dttm` column and a single-column primary key; and one initialized control-table row per selected table.

Clone and install:

```bash
git clone https://github.com/Anuj-Chawda/postgres-snowflake-incremental-etl.git
cd postgres-snowflake-incremental-etl
python -m venv venv
```

Windows PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

macOS / Linux:

```bash
source venv/bin/activate
python -m pip install -r requirements.txt
```

Copy `config.example.yaml` to `config.yaml` and supply PostgreSQL and Snowflake connection settings. For example:

```yaml
tables: "['customers', 'orders']"
```

Place the Snowflake private key at `rsa_key.p8`, and use a compatible local Fernet key at `encryption_key.key`. Populate encrypted password/passphrase fields with:

```bash
python encryption.py
```

Create the required Snowflake target tables and a control table with one record per selected table; initialize its watermark (for example, `1970-01-01 00:00:00`). The current setup is not automatic.

Run from the repository root:

```bash
python delta_load.py
```

The application writes execution logs to `logs/` and returns a failure status if any selected table fails.

## Incremental loading and timezones

The loader selects records at or after the checkpoint:

```sql
SELECT *
FROM source_schema.source_table
WHERE etl_update_dttm >= :last_successful_watermark;
```

Including the boundary timestamp prevents missing a record that arrives later with exactly the previous maximum timestamp. The tradeoff is that boundary-timestamp rows are processed again on each run; the primary-key replacement operation is designed to be idempotent. This does **not** capture backdated arrivals older than the checkpoint or source-side deletes.

For the current example, the loader assumes source `_dttm` values represent UTC and formats target timestamps in `America/New_York`. The checkpoint is calculated from the **original source timestamp before transformation**, so the next PostgreSQL comparison uses the same time basis. Because the target uses `TIMESTAMP_NTZ`, New York local values can be ambiguous across daylight-saving transitions. Storing UTC and converting at query time is preferable for a new production design.

## Testing

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

GitHub Actions runs unit tests on pushes and pull requests targeting `main`; the CI badge above reflects the published workflow status. Manual PostgreSQL/Snowflake checks are intentionally separate from CI because they need private database access. See [Integration testing](docs/INTEGRATION_TESTING.md) for setup and the scenarios verified.

## Design decisions

| Choice | Reason and tradeoff |
|---|---|
| Timestamp watermark instead of CDC | Simple to deploy when the source has reliable update timestamps; does not capture deletes or arbitrarily late backdated records |
| DELETE + INSERT instead of SQL `MERGE` | Explicit, readable SCD Type 1 replacement with transaction and checkpoint control; `MERGE` may reduce work and improve efficiency at scale |
| One table at a time, using Pandas | Easy to debug and test for modest datasets; at 100x volume, move to chunked/streaming extraction, better staging, bulk merge, parallel scheduling, and metrics |
| Single-column primary keys | Supported and checked explicitly; composite keys require a correct multi-column matching strategy before being enabled |

## Known limitations

- Initial Snowflake target tables and control-table records must be provisioned; new-table onboarding is not automatic.
- Only single-column primary keys are supported; tables with other key shapes are rejected.
- Timestamp-based extraction does not propagate source deletes or backdated updates older than the checkpoint.
- Target timestamps are currently stored as New York wall-clock values without an offset; UTC storage would avoid daylight-saving ambiguity.
- Live integration checks are manual and environment-specific; concurrent writers, network loss during COMMIT, and high-volume throughput remain untested.

## Project purpose

This portfolio project illustrates incremental ETL, checkpoint management, source/target validation, transactional data synchronization, failure handling, and automated testing. It is intended as a foundation for further connector and scalability improvements.
