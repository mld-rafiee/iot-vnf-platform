# Phase 5 — Databricks and dbt

## Status: In progress

## Overview

The gold tables of the lakehouse (Phase 4) are copied to Databricks Free
Edition, where dbt builds tested tables for offline work: training on a month
of data, analysis and data tests. The live uses (online learning, scaling
agents) read Prometheus, which is 1 to 2 s fresh; Databricks does not need to
be.

| Step | What | Status |
|------|------|--------|
| 1 | Databricks schema, volume and token | done |
| 2 | Push every 6 hours (CronJob `databricks-push`) | done |
| 3 | dbt models and tests (`dbt/`) | done |
| 4 | Databricks Job: load and dbt after each push | in progress |

## Why push, and why every 6 hours

- Free Edition restricts outbound internet to trusted domains and cannot
  reach the cluster, so the cluster pushes the data.
- Free Edition runs serverless compute only, with a daily quota that is not
  published; when it is exceeded, compute stops for the rest of the day.
  Four loads a day (every 6 hours) instead of 24 keep that use low.

## Step 1: schema, volume and token

In the Databricks SQL editor:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.iot_vnf;
CREATE VOLUME IF NOT EXISTS workspace.iot_vnf.landing;
```

A personal access token (Settings → Developer → Access tokens, 90 days) is
kept only on the operator's machine and in the cluster secret, never in git:

```bash
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com   # address bar, before /?o=
read -s DATABRICKS_TOKEN && export DATABRICKS_TOKEN                 # run alone, paste the token
kubectl -n lakehouse create secret generic databricks \
  --from-literal=host="$DATABRICKS_HOST" --from-literal=token="$DATABRICKS_TOKEN"
```

Test upload (`204` = success):

```bash
echo hello > /tmp/test.txt
curl -s -o /dev/null -w "%{http_code}\n" -X PUT -H "Authorization: Bearer $DATABRICKS_TOKEN" \
  --data-binary @/tmp/test.txt "$DATABRICKS_HOST/api/2.0/fs/files/Volumes/workspace/iot_vnf/landing/test.txt?overwrite=true"
```

## Step 2: push

`pipeline/spark/jobs/databricks_push.py`, CronJob `k8s/lakehouse/databricks-push.yaml`
(minute 30 of every 6th hour, UTC).

For each of `vnf_measurements_1s`, `chain_delay_1s` and `vnf_hop_1s`, the job
uploads one Parquet file per hour through the Databricks Files API:

```
/Volumes/workspace/iot_vnf/landing/<table>/<YYYY-MM-DDTHH>.parquet   (UTC hour)
```

- It lists the files already in the volume and uploads only missing hours,
  so a rerun uploads nothing twice.
- An hour is uploaded once it ended 15 minutes ago (`SETTLE_MINUTES`): by
  then the streaming tables have closed its last second and the export has
  written it. An hour that is incomplete at that time (for example the hour
  in which the lakehouse was restarted) is uploaded as it is.
- The bronze sample stays local.

CI tests the push against a fake Files API (`pipeline/spark/tests/fake_databricks.py`):
every hour of the three tables becomes one file, and a second run uploads
nothing.

Run it once by hand:

```bash
kubectl -n lakehouse create job --from=cronjob/databricks-push databricks-push-manual
kubectl -n lakehouse logs -f job/databricks-push-manual | grep '^{'
```

## Step 3: dbt

The dbt project is in `dbt/` (dbt-databricks 1.13.2, checked with `dbt parse`).

```
landing files (Parquet, per hour)
   │ dbt run-operation load_raw    COPY INTO; loads each file once
   ▼
raw_vnf_measurements_1s, raw_chain_delay_1s, raw_vnf_hop_1s        (tables)
   │ staging models: drop duplicates, split percentile arrays
   ▼
stg_vnf_measurements, stg_chain_delay, stg_vnf_hop                  (views)
   │ mart model: join, incremental (only new seconds)
   ▼
fct_vnf_second       one row per VNF and second: 25 performance metrics
                     + hop delays of the messages that passed the VNF
```

All tables are in `workspace.iot_vnf`. In `fct_vnf_second` the DPI's hop
values are combined over its two chains: means weighted by messages, maxima
as the larger. Percentiles cannot be combined that way; the VNF's p95 is
`processing_delay_p95_s` from Prometheus.

Tests (`dbt build` runs them after the models). They check only the last
day: older data was tested when it was new, and scanning the whole table on
every run would use the limited free compute.

| Test | Rule |
|------|------|
| `not_null`, `accepted_values` | `vnf` is one of the six VNFs; `second` is set |
| `fct_vnf_second_unique` | one row per VNF and second |
| `fct_vnf_second_complete_hours` | 3,600 seconds per VNF and hour |
| `fct_vnf_second_non_negative` | no negative resource, traffic or delay values |

## Step 4: Databricks Job

Job `iot-vnf-dbt`, one dbt task (created in the Databricks UI):

| Setting | Value | Why |
|---------|-------|-----|
| Source | Git provider: `https://github.com/mld-rafiee/iot-vnf-platform`, branch `develop` | the job reads `dbt/` from git on every run |
| Project directory | `dbt` | |
| Commands | `dbt run-operation load_raw`, `dbt build` | load new files, then models and tests; no `dbt deps` (no packages) |
| SQL warehouse | the workspace's one warehouse (2X-Small, Free Edition) | runs the SQL |
| Compute | serverless | runs the dbt program |
| Library | `dbt-databricks==1.13.2` | the version the project was checked with |
| Schedule | `0 50 0/6 * * ?`, UTC | 20 minutes after each push (minute 30) |

Free Edition limits and how the job fits them:

- One task, so well under the 5 concurrent job tasks.
- Four runs a day; `COPY INTO` loads each file once, `fct_vnf_second` adds
  only new seconds, staging models are views (no storage), tests read one day.
- The SQL warehouse stops itself when idle; its auto-stop is set to the
  lowest value the UI allows, so it does not run between jobs.
