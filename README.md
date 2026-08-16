# dbt_partitioning

Generic dbt project with a model table partitioned on disk as
`yyyy/mm/dd/guid_prefix`. It ships two targets in `profiles.yml`:

- `dev_spark` (default) — a **local Spark Connect** server
- `dev_databricks` — a **Databricks** SQL warehouse (see
  [Running against Databricks](#running-against-databricks))

## Layout

- `models/staging/sources.yml` + `stg_source.sql` — a generic source query
  (`select ... from {{ source('raw', 'events') }}`). Point `sources.yml` at
  whatever table your real source lands in.
- `models/marts/fct_events_partitioned.sql` — derives `event_year`,
  `event_month`, `event_day` (from `event_ts`) and `guid_prefix` (first 2
  chars of `guid`), and materializes as a table `partition_by`'d on those
  four columns. On disk this produces:
  ```
  .../event_year=2026/event_month=08/event_day=16/guid_prefix=ab/part-*.parquet
  ```

## How the Spark Connect wiring works

dbt-spark's `method: session` builds a session with:

```python
SparkSession.builder.enableHiveSupport().getOrCreate()
```

dbt-spark itself has no explicit Spark Connect support (no host/port dialing).
But PySpark's own `getOrCreate()` checks the `SPARK_REMOTE` environment
variable *before* dbt-spark ever sees it: if it's set to a `sc://host:port`
URL, PySpark transparently returns a real Spark Connect client session
instead of an embedded one — no code changes to dbt-spark needed. That's
why the profile below doesn't need a host/port; the env var does the work.

## Setup

1. Install dependencies (adjust versions to match your local Spark install):
   ```bash
   pip install -r requirements.txt
   ```

2. Start a local Spark Connect server (requires a local Spark install with
   `sbin/start-connect-server.sh`; match the package version to your Spark
   version):
   ```bash
   $SPARK_HOME/sbin/start-connect-server.sh \
     --packages org.apache.spark:spark-connect_2.12:3.5.1
   ```
   Wait for `Spark Connect server started at: ...:15002` in the logs.

3. Point dbt at the running server:
   ```bash
   export SPARK_REMOTE=sc://localhost:15002
   ```

4. Use the profile in this repo (either copy `profiles.yml` to `~/.dbt/`,
   merge it into your existing one, or pass `--profiles-dir .`):
   ```bash
   dbt debug --profiles-dir .
   dbt run --profiles-dir .
   ```

5. Stop the server when done:
   ```bash
   $SPARK_HOME/sbin/stop-connect-server.sh
   ```

## Running against Databricks

The `dev_databricks` target in `profiles.yml` uses the `dbt-databricks`
adapter (installed via `requirements.txt`) and reads all connection details
from environment variables. Put them in `.env` (git-ignored, since it holds
a token):

```bash
export DBT_DATABRICKS_HOST=adb-<workspace>.azuredatabricks.net   # no https://
export DBT_DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
export DBT_DATABRICKS_TOKEN=<personal-access-token>
export DBT_CATALOG=<unity-catalog-name>
export DBT_SCHEMA=<target-schema>
export DBT_EXTERNAL_LOCATION=s3://<bucket>/<key location>
```

dbt does not load `.env` automatically — source it first, then pick the
target explicitly:

```bash
source .env
.venv/bin/dbt run --profiles-dir . --target dev_databricks
```

### External parquet table

Unity Catalog managed tables must be Delta, so to keep the mart in parquet
(matching the local Spark target) it is created as an **external** table:
`fct_events_partitioned.sql` sets a `location` config from
`DBT_EXTERNAL_LOCATION` when — and only when — the target is Databricks.

The stock dbt-databricks adapter only supports `location_root` and always
appends the model name to it. `macros/location_clause.sql` overrides the
adapter's macro to honor an explicit `location` config verbatim (falling
back to stock behavior when it isn't set), so the data lands exactly at:

```
$DBT_EXTERNAL_LOCATION/event_year=.../event_month=.../event_day=.../guid_prefix=.../part-*.parquet
```

To place a model at a subpath, concatenate in its config, e.g.
`location=env_var('DBT_EXTERNAL_LOCATION') ~ '/some_subdir'`.

Prerequisites on the Databricks side:

- The S3 path must be covered by a Unity Catalog **external location** with
  an attached storage credential, and the token's principal needs
  `CREATE EXTERNAL TABLE` on it.
- The schemas (`$DBT_SCHEMA` and `partitioned_mart`, from the marts
  `+schema` config) must exist, or the principal must be allowed to create
  them. Note the custom `generate_schema_name` macro uses custom schema
  names verbatim — the mart lands in `$DBT_CATALOG.partitioned_mart`, not
  `$DBT_CATALOG.${DBT_SCHEMA}_partitioned_mart`.

## Notes

- `sources.yml` describes a placeholder `raw.events` table — swap in your
  actual source before running against real data.
- `guid_prefix` uses a 2-character prefix; adjust the `substring(guid, 1, 2)`
  length in `fct_events_partitioned.sql` to control partition fan-out.
