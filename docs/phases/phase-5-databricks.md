# Phase 5: Databricks and dbt

## Status: Complete ✅

## Overview

Phase 5 copies the lakehouse tables (Phase 4) to Databricks Free Edition and
builds tested tables there with dbt, for offline work: training on a month of
data, analysis and data tests.

```text
Kubernetes (NREC)                                Databricks Free Edition
─────────────────                                ───────────────────────
gold/vnf_measurements_1s ─┐                      /Volumes/workspace/iot_vnf/landing/
gold/chain_delay_1s ──────┼─ databricks-push ──►   <table>/<YYYY-MM-DDTHH>.parquet
gold/vnf_hop_1s ──────────┘  CronJob, every 6 h        │
                             (Files API, HTTPS)         │ Job iot-vnf-dbt, every 6 h
                                                        ▼
                                                 dbt run-operation load_raw (COPY INTO)
                                                 raw_* tables
                                                        │ dbt build
                                                        ▼
                                                 stg_* views ──► fct_vnf_second
                                                 + 6 data tests
```

By the end of this phase you have:

- A Databricks schema `workspace.iot_vnf` with a volume `landing` for files
- A CronJob that uploads every complete hour of the three gold tables as one
  Parquet file, every 6 hours, without uploading any hour twice
- A dbt project (`dbt/`) that loads the files, cleans them and builds the
  training table `fct_vnf_second`: one row per VNF and second
- Six dbt tests that check the new data on every run
- A Databricks Job that runs dbt 20 minutes after each upload
- CI that runs the upload against a fake Databricks API

---

## Background

### Two kinds of use, two stores

| Use | Needs | Store |
|-----|-------|-------|
| Online learning, scaling agents | values 1 to 2 s old | Prometheus (Phase 3) |
| Forecasting models, analysis, paper | a month of complete, tested data | Databricks (this phase) |

Databricks does not need to be fresh; it needs to be complete and correct.

### Why the cluster pushes

Databricks Free Edition restricts outbound internet access to trusted
domains, so Databricks cannot fetch data from the cluster. The cluster sends
it, through the Databricks Files API over HTTPS, with a personal access
token.

### Why every 6 hours

Free Edition runs serverless compute only, with a daily quota that is not
published; when it is exceeded, compute stops for the rest of the day. Each
load and dbt run uses some of it. Four runs a day keep that use low, and data
at most a quarter of a day old is fresh enough for offline work.

### Why Parquet files per hour, not the Delta tables

- One file per table and hour is easy to list: the files already in the
  volume show which hours are uploaded, without extra bookkeeping.
- `COPY INTO` loads each file once, even when it runs again.
- The local Delta tables keep their own log and checkpoints; copying them as
  Delta would copy that history as well.

### Why dbt

dbt keeps every transformation as a SQL file in git and checks the result
with tests on every run. Anyone can rebuild the tables from the files, and a
broken hour is found before it is used for training.

### Where each part runs

| Part | Runs on |
|------|---------|
| Upload job (Spark + Python) | Kubernetes, namespace `lakehouse`, `tool-node-1` |
| dbt program | Databricks serverless compute |
| SQL that dbt generates | the workspace's SQL warehouse (2X-Small) |
| dbt project | read from GitHub (`dbt/`, branch `develop`) on every run |

### Free Edition limits

| Limit | How this phase fits |
|-------|---------------------|
| Serverless compute only | dbt task on serverless compute |
| One SQL warehouse, 2X-Small | the job uses it |
| At most 5 concurrent job tasks | one task |
| Daily compute quota, not published | 4 runs a day; each file loaded once; `fct_vnf_second` adds only new seconds; staging models are views; tests read one day |
| No access from outside | the cluster pushes |

---

## Step 1: Schema, volume and token

In the Databricks SQL editor:

```sql
SHOW CATALOGS;                                   -- Free Edition: workspace
CREATE SCHEMA IF NOT EXISTS workspace.iot_vnf;
CREATE VOLUME IF NOT EXISTS workspace.iot_vnf.landing;
```

A **schema** holds tables; a **volume** holds files.

Create a token: profile (top right) → **Settings** → **Developer** →
**Access tokens** → **Generate new token** (name `iot-vnf-push`, 90 days). The
token is shown once. It is kept only on the operator's machine and in the
cluster secret, never in git.

The workspace address is the part of the browser address before `/?o=`:

```text
https://dbc-b0c13728-65b1.cloud.databricks.com/?o=7474644803934405
└──────────── host ─────────────────────────┘   └─ workspace ID ─┘
```

Set both, each command on its own (`read -s` takes the next line as the token):

```bash
export DATABRICKS_HOST=https://dbc-....cloud.databricks.com
read -s DATABRICKS_TOKEN && export DATABRICKS_TOKEN      # paste only the token
echo ${#DATABRICKS_TOKEN} ${DATABRICKS_TOKEN:0:4}         # length and "dapi"
```

Test an upload (`204` = success):

```bash
echo hello > /tmp/test.txt
curl -s -o /dev/null -w "%{http_code}\n" -X PUT \
  -H "Authorization: Bearer $DATABRICKS_TOKEN" --data-binary @/tmp/test.txt \
  "$DATABRICKS_HOST/api/2.0/fs/files/Volumes/workspace/iot_vnf/landing/test.txt?overwrite=true"
```

| Code | Meaning |
|------|---------|
| `204` | uploaded |
| `000` | no connection: wrong host |
| `401`, `403` | token wrong or expired |
| `404` | volume missing |

Store both in the cluster for the upload job:

```bash
kubectl -n lakehouse create secret generic databricks \
  --from-literal=host="$DATABRICKS_HOST" --from-literal=token="$DATABRICKS_TOKEN"
kubectl -n lakehouse get secret databricks -o jsonpath='{.data}' | jq 'keys'   # ["host","token"]
```

Renew the token before it expires (90 days):

```bash
kubectl -n lakehouse create secret generic databricks \
  --from-literal=host="$DATABRICKS_HOST" --from-literal=token="$DATABRICKS_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -
```

---

## Step 2: Upload every 6 hours

| File | Content |
|------|---------|
| `pipeline/spark/jobs/databricks_push.py` | the upload |
| `infra/helm/iot-vnf-platform/templates/lakehouse/databricks-push.yaml` | CronJob, `30 */6 * * *` (UTC), reads the secret |

For each of `vnf_measurements_1s`, `chain_delay_1s` and `vnf_hop_1s` the job:

1. creates the directory in the volume, if missing (`PUT /api/2.0/fs/directories/...`);
2. lists the files already there (`GET`, all pages);
3. selects the hours that are in the table, ended at least 15 minutes ago
   (`SETTLE_MINUTES`) and have no file yet;
4. writes each such hour as one Parquet file and uploads it
   (`PUT /api/2.0/fs/files/...`).

```text
/Volumes/workspace/iot_vnf/landing/vnf_measurements_1s/2026-12-18T09.parquet   (UTC hour)
```

The bronze sample stays local. Hours are compared as epoch seconds, because
Python datetimes from Spark use the local time zone.

| Setting | Value | Meaning |
|---------|-------|---------|
| `VOLUME_PATH` | `/Volumes/workspace/iot_vnf/landing` | target directory |
| `SETTLE_MINUTES` | 15 | the streaming tables have closed the hour's last second and the export has written it |
| `DATABRICKS_HOST`, `DATABRICKS_TOKEN` | from secret `databricks` | address and token |

Measured: one hour of `vnf_measurements_1s` is about 1.4 MB; uploading one
hour of one table takes 10 to 15 s (Spark selects the hour, writes the file,
uploads it). The first run uploaded 27 hours of `vnf_measurements_1s` and 22
of each delay table; later runs upload about 6 per table.

Run it once by hand:

```bash
kubectl -n lakehouse create job --from=cronjob/databricks-push databricks-push-manual
kubectl -n lakehouse get pods -l job-name=databricks-push-manual       # wait for Running
kubectl -n lakehouse logs -f job/databricks-push-manual | grep '^{'
```

`kubectl logs -f` waits only 20 s for the pod; while the image is pulled it
prints `timed out waiting for the condition`, and the job keeps running.

Check in Databricks:

```sql
SELECT regexp_extract(path, 'landing/([^/]+)/', 1) AS table_name, count(*) AS files
FROM read_files('/Volumes/workspace/iot_vnf/landing/*/*.parquet', format => 'binaryFile')
GROUP BY 1;
```

**CI** (`spark-lakehouse-test`) runs the upload against a fake Files API
(`pipeline/spark/tests/fake_databricks.py`, listing in pages of 2): every hour
of the three tables becomes one file, and a second run uploads nothing.

---

## Step 3: dbt

| File | Content |
|------|---------|
| `dbt/dbt_project.yml` | project; tables in `workspace.iot_vnf` |
| `dbt/macros/load_raw.sql` | `COPY INTO` for the three raw tables |
| `dbt/macros/generate_schema_name.sql` | use `iot_vnf` as it is |
| `dbt/models/sources.yml` | the raw tables |
| `dbt/models/staging/*.sql` | `stg_vnf_measurements`, `stg_chain_delay`, `stg_vnf_hop` (views) |
| `dbt/models/marts/fct_vnf_second.sql` | the training table (incremental) |
| `dbt/models/marts/marts.yml`, `dbt/tests/*.sql` | tests |

```text
landing files ──(dbt run-operation load_raw: COPY INTO)──► raw_vnf_measurements_1s
                                                           raw_chain_delay_1s
                                                           raw_vnf_hop_1s
      ──(staging: one row per key, percentile arrays split)──► stg_* (views)
      ──(mart: join per VNF and second, only new seconds)────► fct_vnf_second
```

- **Raw tables** take their columns from the files (`mergeSchema`). `COPY
  INTO` skips files it has loaded before.
- **Staging** keeps one row per key and splits the `[p50, p95, p99]` arrays
  of `chain_delay_1s` into columns.
- **`fct_vnf_second`**: one row per VNF and second; the 25 performance
  metrics and the delays of the messages that passed the VNF in that second
  (`hop_messages`, `hop_processing_mean_s`, `hop_processing_max_s`,
  `hop_transit_mean_s`, `hop_transit_max_s`). The DPI is in both chains; its
  hop values are combined over the chains (means weighted by messages, maxima
  as the larger). Percentiles cannot be combined that way; the VNF's p95 is
  `processing_delay_p95_s` from Prometheus. Hop columns are null where the
  lakehouse has no message data. Each run adds the seconds after the newest
  one in the table, with 2 hours of overlap (merge on VNF and second).

Tests, on the last day of data (older data was tested when it was new, and
scanning the whole table on every run would use the limited compute):

| Test | Rule |
|------|------|
| `not_null` (`vnf`, `second`) | both set |
| `accepted_values` (`vnf`) | one of the six VNFs |
| `fct_vnf_second_unique` | one row per VNF and second |
| `fct_vnf_second_complete_hours` | 3,600 seconds per VNF and hour |
| `fct_vnf_second_non_negative` | no negative resource, traffic or delay values |

The project was checked with `dbt parse` (dbt-core 1.12.8, dbt-databricks
1.13.2) before the first run.

---

## Step 4: Databricks Job

**Jobs & Pipelines** → **Create** → **Job** `iot-vnf-dbt`, one task:

| Setting | Value | Why |
|---------|-------|-----|
| Type | dbt | |
| Source | Git provider, `https://github.com/mld-rafiee/iot-vnf-platform`, branch `develop` | read from git on every run |
| Project directory | `dbt` | |
| Commands | `dbt run-operation load_raw`, `dbt build` | load new files, then models and tests; no `dbt deps` (no packages) |
| SQL warehouse | Serverless Starter Warehouse (2X-Small) | the only one in Free Edition |
| Warehouse catalog, schema | `workspace`, `iot_vnf` | |
| dbt CLI compute | Serverless | |
| Environment and Libraries | `dbt-databricks==1.13.2` | the checked version |
| Retries | none | a failing test fails the same way again and uses compute each time |
| Schedule | `0 50 0/6 * * ?`, time zone UTC | 20 minutes after each upload |

The Serverless Starter Warehouse is created by Databricks and could not be
edited from this account; it stops after 10 minutes without queries, so each run
leaves it idle for up to 10 minutes.

### First run (2026-12-19)

| Step | Result |
|------|--------|
| `load_raw` | `raw_vnf_measurements_1s` 756,000 rows (35 hours x 21,600); `raw_chain_delay_1s` 699,448; `raw_vnf_hop_1s` 544,586 |
| `dbt build` | 3 views, `fct_vnf_second`, 6 tests: all passed, 12.5 s |

Check the training table:

```sql
SELECT vnf, count(*) AS seconds, min(second) AS first, max(second) AS last,
       round(avg(cpu_cores), 2) AS avg_cpu,
       round(avg(hop_processing_mean_s) * 1000, 2) AS avg_proc_ms
FROM workspace.iot_vnf.fct_vnf_second
GROUP BY vnf ORDER BY vnf;
```

---

## Known limitations

- An hour is uploaded once. An hour that is incomplete when it is uploaded
  (for example the hour in which the lakehouse was restarted) stays
  incomplete in Databricks; `fct_vnf_second_complete_hours` checks only
  `vnf_measurements_1s`, which the export writes whole.
- Tests check the last day. A problem older than a day that was not present
  when the data was new is not found.
- The token expires after 90 days; the upload then fails with `401` until the
  secret is renewed.
- The Free Edition quota is not published; if it is exceeded, the job waits
  for the next day.
- Data quality of the live data in Prometheus is not checked here (Phase 6).

## Files

| File | Purpose |
|------|---------|
| `pipeline/spark/jobs/databricks_push.py` | upload of the hourly files |
| `pipeline/spark/tests/test_databricks_push.py` | unit tests (hour selection, file names) |
| `pipeline/spark/tests/fake_databricks.py` | fake Files API for CI |
| `infra/helm/iot-vnf-platform/templates/lakehouse/databricks-push.yaml` | CronJob |
| `dbt/` | dbt project |
| `.github/workflows/spark-lakehouse-test.yml` | CI, including the upload test |
