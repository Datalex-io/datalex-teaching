# Phase 1 — S3 → PostgreSQL Staging (Batch Ingestion)

This script loads daily CSV exports from S3 (AWS, or the local S3-compatible store of the lab) into PostgreSQL **staging** tables, writes a **manifest** for traceability, and **archives** processed files.

## What you build

**Pattern:** `incoming → staging → manifest → archive`

- **Incoming:** immutable daily files
- **Staging:** raw tables (no data quality checks here)
- **Manifest:** a JSON trace of what was processed
- **Archive:** processed files moved out of `incoming/`

---

## S3 layout (required)

```
s3://<bucket>/saas-export/
  incoming/
    batch_date=YYYY-MM-DD/
      full/
        tenants.csv
        users.csv
        features.csv
      incremental/
        feature_usage.csv

  manifests/
    batch_date=YYYY-MM-DD/
      run_id=<uuid>.json

  archive/
    batch_date=YYYY-MM-DD/
      run_id=<uuid>/
        full/
        incremental/
```

The lab ships three days of exports: `2025-01-01`, `2025-01-02`, `2025-01-03`.
Days 2 and 3 contain role changes, a tenant move and new users: you need them in phase 1.2 (SCD2).
They are produced by `installation/generate_seed_days.py` (deterministic, already run).

---

## Setup

### 1. Start the environment

```bash
cd installation
docker compose up -d
```

This starts PostgreSQL (database `eseo`), pgAdmin (http://localhost:8080) and a local S3 store
(API http://localhost:9000, admin UI http://localhost:9001, bucket `eseo-modern-data-stack-phase1`).
The staging tables are created automatically by `installation/initdb/01_init.sql`:

| Table | Load mode |
|---|---|
| `staging.tenant` | FULL (truncate + load) |
| `staging.user` | FULL (truncate + load) |
| `staging.feature` | FULL (truncate + load) |
| `staging.feature_usage` | APPEND, one batch per `batch_date` |

> `user` is a reserved word in PostgreSQL: always write `staging.user`, never `user` alone.

### 2. Install the Python dependencies

```bash
cd script
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

---

## Configuration (environment variables)

| Variable | Required | Value for the local lab |
|---------|----------|---------|
| S3_BUCKET | yes | eseo-modern-data-stack-phase1 |
| S3_PREFIX | no (default `saas-export`) | saas-export |
| BATCH_DATE | yes | 2025-01-01 |
| PG_DSN | yes | postgresql://postgres:postgres@localhost:5432/eseo |
| S3_ENDPOINT_URL | local S3 only | http://localhost:9000 |
| S3_FORCE_PATH_STYLE | local S3 only | true |
| AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY | local S3 only | minioadmin / minioadmin |
| AWS_REGION | no | eu-west-1 |
| AWS_PROFILE | AWS only | myprofile |
| VERBOSE | no | true |

---

## Run on the local S3 (default for the lab)

```bash
unset AWS_PROFILE # if needed

export S3_ENDPOINT_URL="http://localhost:9000"
export S3_FORCE_PATH_STYLE="true"
export AWS_ACCESS_KEY_ID="minioadmin"
export AWS_SECRET_ACCESS_KEY="minioadmin"

export S3_BUCKET="eseo-modern-data-stack-phase1"
export S3_PREFIX="saas-export"
export BATCH_DATE="2025-01-01"

export PG_DSN="postgresql://postgres:postgres@localhost:5432/eseo"

python phase1_s3_to_staging.py
```

Windows PowerShell: replace `export NAME="value"` with `$env:NAME="value"`.

## Run on AWS (using a named profile)

Upload the content of `installation/seed/` to your own bucket first, then:

```bash
unset S3_ENDPOINT_URL
unset S3_FORCE_PATH_STYLE
unset AWS_ACCESS_KEY_ID
unset AWS_SECRET_ACCESS_KEY

export AWS_PROFILE="myprofile" # if needed
export AWS_REGION="eu-west-1"

export S3_BUCKET="my-student-bucket"
export S3_PREFIX="saas-export"
export BATCH_DATE="2025-01-01"

export PG_DSN="postgresql://postgres:postgres@localhost:5432/eseo"

python phase1_s3_to_staging.py
```

---

## Expected result

After `BATCH_DATE=2025-01-01`:

| Table | Rows |
|---|---|
| staging.tenant | 14 |
| staging.user | 142 |
| staging.feature | 19 |
| staging.feature_usage | 2203 |

```sql
SELECT 'tenant', COUNT(*) FROM staging.tenant
UNION ALL SELECT 'user', COUNT(*) FROM staging.user
UNION ALL SELECT 'feature', COUNT(*) FROM staging.feature
UNION ALL SELECT 'feature_usage', COUNT(*) FROM staging.feature_usage;
```

The data is dirty on purpose (duplicates, empty roles, negative durations...): staging keeps it as is, phase 1.2 deals with it.

Then, in the bucket:

- manifest written to `saas-export/manifests/batch_date=2025-01-01/run_id=<uuid>.json`
- files moved to `saas-export/archive/batch_date=2025-01-01/run_id=<uuid>/`

`staging.feature_usage` after each day: 2203 → 3005 (day 2) → 3807 (day 3).

---

## Replay a batch

The loader is replayable: FULL tables are truncated and reloaded, and the rows of the batch are
deleted from `staging.feature_usage` before being loaded again (column `batch_date`).

Processed files leave `incoming/`. To replay a day, put the seed back first:

```bash
cd installation
docker compose run --rm s3_init      # uploads ./seed again
```

Start again from zero (drops the database and the bucket): `docker compose down -v && docker compose up -d`.

---

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `NoSuchBucket` | `S3_BUCKET` is not `eseo-modern-data-stack-phase1`, or `s3_init` has not finished: `docker compose logs s3_init` |
| `No CSV files found under: s3://…/incoming/batch_date=…/` | Wrong `S3_PREFIX` (it is `saas-export`, no final s), wrong `BATCH_DATE`, or the batch was already processed and archived: see "Replay a batch" |
| `relation "staging.feature" does not exist` | The init script did not run because the PostgreSQL volume already existed: `docker compose down -v && docker compose up -d` |
| `column "batch_date" of relation "feature_usage" does not exist` | Same cause: old volume created before this column was added |
| `connection refused` on port 5432, or wrong database | Another PostgreSQL is running (local install, or the `advanced_sql` stack): stop it |
| `port is already allocated` | Another container uses 5432, 8080, 9000 or 9001: stop it or change the left-hand port in `docker-compose.yaml` |

---

## Next step

**Phase 1.2 — Staging → Data Warehouse**

You will:
- apply data quality rules
- store rejected rows
- write audit metrics
- load trusted tables into dw.*
