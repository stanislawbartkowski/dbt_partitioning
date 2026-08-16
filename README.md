# dbt_partitioning

Generic dbt project running against a **local Spark Connect** server, with a
model table partitioned on disk as `yyyy/mm/dd/guid_prefix`.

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

## Notes

- `sources.yml` describes a placeholder `raw.events` table — swap in your
  actual source before running against real data.
- `guid_prefix` uses a 2-character prefix; adjust the `substring(guid, 1, 2)`
  length in `fct_events_partitioned.sql` to control partition fan-out.
