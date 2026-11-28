# Manual PostgreSQL–Snowflake integration testing

These tests are optional and use **dedicated test resources**. They must not run against a production database. They are separate from GitHub Actions unit tests and require private connection settings that are not committed.

## Test environment

Provision a local PostgreSQL database (for example, `etl_test_db`) with a `public.etl_integration_test` table:

```sql
CREATE TABLE public.etl_integration_test (
    customer_id INTEGER PRIMARY KEY,
    customer_name TEXT,
    etl_update_dttm TIMESTAMP WITHOUT TIME ZONE
);
```

In a **dedicated Snowflake test database** (use a neutral name such as `ETL_TEST_DB`), create a schema `ETL_INTEGRATION_TEST` containing a matching target table and a `CONTROL_TABLE`. The control table stores `TABLE_NAME`, `MAX_ETL_UPDATE_DTTM`, `LAST_SYNC_DTTM`, `LAST_SYNC_STATUS`, and `COMMENT`. Provision exactly one checkpoint row for `etl_integration_test` with a starting watermark such as `1970-01-01 00:00:00`.

Create an ignored `config.integration.yaml` from your private local config and set only the test resources:

```yaml
pg_host: localhost
pg_database: etl_test_db
pg_schema: public
sf_database: ETL_TEST_DB          # example; use your own isolated test database
sf_schema: ETL_INTEGRATION_TEST
tables: "['etl_integration_test']"
```

Retain your own connection, role, warehouse, and encryption settings. Encrypt the local PostgreSQL password with `python encryption.py config.integration.yaml`. Keep all config files containing credentials, encryption keys, and private keys outside version control. The manual scripts check for the local test source, selected table, and isolated Snowflake schema. Review their safety checks before executing them.

## Run the manual checks

From the repository root:

```powershell
python -m tests.manual_postgres_reconnect
python -m tests.manual_integration_run
python -m tests.manual_snowflake_rollback
```

The first script uses the ignored **integration configuration**, not the regular ETL configuration. The rollback script expects a particular fixture state; review its baseline assertions before running. The pipeline runner's return message alone does not establish success—verify target rows, checkpoint and status as well.

## Scenarios previously verified manually

| Scenario | Observed behavior |
|---|---|
| Connection replacement | A new PostgreSQL connection successfully executed `SELECT 1` |
| Initial extraction | Three customer records loaded into Snowflake |
| Source watermark | The original UTC source timestamp was preserved in the checkpoint rather than the converted target timestamp |
| No-change rerun (strict `>` version) | No rows selected; target row count and checkpoint unchanged |
| Incremental INSERT | A fourth customer was loaded without duplicates |
| Incremental UPDATE | Customer 102 was replaced while preserving four unique keys |
| Manual SQL rollback | Invalid INSERT raised an error; original target state and checkpoint remained |
| Python rollback | Real DELETE and INSERT ran inside the transaction; injected checkpoint failure rolled back target changes and preserved the checkpoint |

**Scope:** These are observations from a specific fixture and earlier implementation, not automatic integration tests. With the inclusive `>=` boundary filter, no-change reruns may intentionally reprocess the last-timestamp records; the important invariant is unchanged logical target data and checkpoint. No unexpected mid-query disconnect or network loss during COMMIT was simulated.

## Repeatable checks for a new deployment

After setting up an isolated environment, verify the target's row count and unique keys, the source-aligned watermark, unchanged data after a rerun, a newly inserted record, an updated existing key, and rollback preservation of both target state and checkpoint. Always use throwaway test data for destructive or failure injection cases.
