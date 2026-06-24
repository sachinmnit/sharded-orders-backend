# Orders Sharded Backend

A production-oriented Node.js API that ingests order CSV files via streaming, stores rows across two application-level PostgreSQL shards, and archives uploads to Google Cloud Storage.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Prerequisites](#prerequisites)
3. [Local Setup (No Docker)](#local-setup-no-docker)
4. [Google Cloud Storage & ADC](#google-cloud-storage--adc)
5. [Running the Application](#running-the-application)
6. [API Reference](#api-reference)
7. [CSV Format](#csv-format)
8. [Load Test Evidence](#load-test-evidence)
9. [Design Trade-offs](#design-trade-offs)
10. [Troubleshooting](#troubleshooting)

---

## Architecture Overview

```
  HTTP request (chunk stream)
           │
           ▼
  ┌────────────────────┐
  │  POST /upload      │
  │  busboy parser     │  ← req piped directly; no full-file RAM buffer
  └─────────┬──────────┘
            │  file field stream (chunk-by-chunk)
            ▼
  ┌────────────────────┐
  │     teeStream()    │  ← each chunk forked to two PassThrough branches
  └─────────┬──────────┘
            │
   ┌────────┴────────┐
   ▼                 ▼
┌──────────┐   ┌──────────────┐
│ GCS      │   │ csv-parser   │
│ upload   │   │ (row stream) │
└──────────┘   └──────┬───────┘
                      │
               batch × 500
                      │
        ┌─────────────┴─────────────┐
        │ getShardIndex(customer_id) │
        └─────────────┬─────────────┘
      ┌───────────────┴───────────────┐
      ▼                               ▼
┌──────────────┐               ┌──────────────┐
│orders_shard_0│               │orders_shard_1│
│ (PostgreSQL) │               │ (PostgreSQL) │
└──────────────┘               └──────────────┘
```

### Streaming Upload Pipeline

The upload endpoint never loads the full CSV into memory. Instead:

1. **busboy** parses `multipart/form-data` directly from the raw `req` stream (Express `json()` middleware does not touch multipart bodies).
2. When the `file` field arrives, busboy exposes it as a **chunk-by-chunk Readable**.
3. **`teeStream()`** forwards each chunk to two `PassThrough` branches (GCS + `csv-parser`) using async iteration with per-branch drain — safe when CSV parsing pauses during DB batch flushes.
4. **Backpressure** is coordinated per branch: a slow CSV consumer cannot truncate the GCS stream (prevents `Premature close` errors on large files).
5. Validated rows accumulate in **500-row batches**, are split by shard, and inserted atomically per shard (`BEGIN` → `pg-format` bulk `INSERT` → `ON CONFLICT (order_id) DO NOTHING` → `COMMIT`).
6. **Idempotent re-uploads:** duplicate `order_id` values are skipped silently instead of failing the batch with a primary-key violation.

Peak memory is bounded by in-flight chunk buffers, parser state, and the current 500-row batch — not by total file size.

### Application-Level Sharding

Both shard databases share an identical schema (`schema.sql`). Routing is **deterministic**: every `customer_id` is hashed (djb2-style) and mapped to shard `0` or `1` via modulo. The same customer always lands on the same shard, which makes `GET /orders?customerId=` a single-shard query with no scatter-gather overhead.

`order_id` is **not** the shard key. A lookup by order ID uses the **scatter-gather** pattern: both pools are queried in parallel with `Promise.all`, and the first non-null result is returned.

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Node.js | ≥ 18 | Runtime |
| PostgreSQL | 14+ recommended | Two local shard databases |
| Google Cloud SDK (`gcloud`) | latest | Application Default Credentials for GCS |
| A GCS bucket | — | CSV archive storage |

**Key npm dependencies:** `express`, `busboy`, `csv-parser`, `pg`, `pg-format`, `@google-cloud/storage`, `uuid`, `dotenv`.

---

## Local Setup (No Docker)

### 1. Install dependencies

```bash
cd Backend_solution
npm install
```

### 2. Create the two shard databases

Open `psql` as a superuser (adjust user/host as needed):

```bash
psql -U postgres -h localhost -p 5432
```

```sql
CREATE DATABASE orders_shard_0;
CREATE DATABASE orders_shard_1;
```

Apply the schema to **both** databases:

```bash
psql -U postgres -h localhost -p 5432 -d orders_shard_0 -f schema.sql
psql -U postgres -h localhost -p 5432 -d orders_shard_1 -f schema.sql
```

**Upgrading an existing database** (if `order_date` was previously `DATE`):

```bash
psql -U postgres -h localhost -p 5432 -d orders_shard_0 -f schema-migration.sql
psql -U postgres -h localhost -p 5432 -d orders_shard_1 -f schema-migration.sql
```

### 3. Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` with your local PostgreSQL credentials and GCS bucket name:

```env
PORT=3000

SHARD_0_HOST=localhost
SHARD_0_PORT=5432
SHARD_0_USER=postgres
SHARD_0_PASSWORD=your_password
SHARD_0_DATABASE=orders_shard_0

SHARD_1_HOST=localhost
SHARD_1_PORT=5432
SHARD_1_USER=postgres
SHARD_1_PASSWORD=your_password
SHARD_1_DATABASE=orders_shard_1

GCS_BUCKET_NAME=your-bucket-name
```

---

## Google Cloud Storage & ADC

This project uses **Application Default Credentials (ADC)** — no service-account key file is required for local development.

### Step-by-step ADC setup

1. **Install the Google Cloud SDK**  
   https://cloud.google.com/sdk/docs/install

2. **Authenticate your user account**

   ```bash
   gcloud auth login
   ```

3. **Set your active project**

   ```bash
   gcloud config set project YOUR_PROJECT_ID
   ```

4. **Create ADC credentials for local applications**

   ```bash
   gcloud auth application-default login
   ```

   This writes credentials to a well-known path (e.g. `%APPDATA%\gcloud\application_default_credentials.json` on Windows). The `@google-cloud/storage` client picks them up automatically.

5. **Create a GCS bucket** (if you don't have one)

   ```bash
   gcloud storage buckets create gs://YOUR_BUCKET_NAME --location=US
   ```

6. **Grant your account write access** to the bucket (usually already granted if you own the project).

7. Set `GCS_BUCKET_NAME=YOUR_BUCKET_NAME` in `.env`.

Uploaded CSV files are stored under `orders-uploads/<timestamp>-<filename>`.

---

## Running the Application

```bash
npm start
```

Development mode with auto-reload (Node ≥ 18):

```bash
npm run dev
```

Health check:

```bash
curl http://localhost:3000/health
```

---

## API Reference

### `POST /upload-orders`

Upload a CSV file for true streaming ingest and GCS archival. The request body is parsed chunk-by-chunk via **busboy** — the server never buffers the entire file in RAM.

**Request:** `multipart/form-data` with field name `file`.

**Constraints:**
- Field name must be `file`
- Only `.csv` files are accepted
- Maximum file size: 50 MB (configurable via `MAX_FILE_SIZE` in `routes.js`)

```bash
curl -X POST http://localhost:3000/upload-orders \
  -F "file=@orders.csv"
```

**Response (200) — first upload (new rows):**

```json
{
  "message": "Upload processed successfully",
  "gcsObject": "gs://your-bucket/orders-uploads/...",
  "stats": {
    "totalRows": 10000,
    "inserted": 10000,
    "skipped": 0,
    "malformedCount": 0,
    "duplicateCount": 0,
    "insertErrorCount": 0,
    "durationMs": 24500,
    "batchesProcessed": 20
  },
  "malformedRows": [],
  "malformedLogPath": null,
  "insertErrors": []
}
```

**Response (200) — re-uploading the same file (idempotent, verified 10k rows):**

```json
{
  "message": "Upload processed successfully",
  "gcsObject": "gs://sachin-orders-bucket-84729/orders-uploads/2026-06-24T16-27-53-198Z-orders-10k.csv",
  "stats": {
    "totalRows": 10000,
    "inserted": 0,
    "skipped": 10000,
    "malformedCount": 0,
    "duplicateCount": 10000,
    "insertErrorCount": 0,
    "durationMs": 26830,
    "batchesProcessed": 20
  },
  "malformedRows": [],
  "malformedLogPath": null,
  "insertErrors": []
}
```

#### Upload stats fields

| Field | Meaning |
|-------|---------|
| `totalRows` | Data rows read from the CSV (excluding header) |
| `inserted` | Rows newly written to PostgreSQL |
| `skipped` | Rows ignored because `order_id` already exists (`ON CONFLICT DO NOTHING`) |
| `duplicateCount` | Same value as `skipped` — explicit duplicate counter |
| `malformedCount` | Rows that failed CSV validation (bad UUID, missing fields, etc.) |
| `insertErrorCount` | Shard batches that failed due to unexpected DB errors |
| `durationMs` | End-to-end processing time for the upload (milliseconds) |
| `batchesProcessed` | Number of 500-row batches flushed to the database |

Malformed rows are listed in `malformedRows` and do not increment `skipped`. Duplicate rows are handled idempotently and never appear in `insertErrors`.

> **Note:** Each upload still creates a new GCS object (timestamped path). Only PostgreSQL ingest is idempotent; GCS keeps every upload as an audit copy.

> **After code changes:** restart the server (`Ctrl+C`, then `npm start`) so Node picks up updates to `routes.js`.

---

### `GET /orders/:orderId` (Scatter-Gather)

Fetch a single order by UUID. Queries both shards in parallel.

```bash
curl http://localhost:3000/orders/550e8400-e29b-41d4-a716-446655440000
```

---

### `GET /orders?customerId=` (Shard-Routed)

Fetch all orders for a customer. Routes directly to the shard determined by `getShardPool(customerId)`.

```bash
curl "http://localhost:3000/orders?customerId=cust-12345"
```

**Response (200):**

```json
{
  "shard": 1,
  "count": 3,
  "orders": [ ... ]
}
```

---

## CSV Format

Required columns (header names are case-insensitive):

| Column | Type | Example |
|--------|------|---------|
| `order_id` | UUID | `550e8400-e29b-41d4-a716-446655440000` |
| `customer_id` | string | `cust-12345` |
| `order_date` | ISO 8601 timestamp (`TIMESTAMPTZ`) | `2024-06-15T10:00:00Z` or `2024-06-15` |
| `order_amount` | number ≥ 0 | `149.99` |
| `status` | string | `completed` |

**Example `orders.csv`:**

```csv
order_id,customer_id,order_date,order_amount,status
550e8400-e29b-41d4-a716-446655440000,cust-001,2024-01-15T09:30:00Z,99.50,completed
6ba7b810-9dad-11d1-80b4-00c04fd430c8,cust-002,2024-02-20T14:00:00Z,250.00,pending
```

Date-only values (e.g. `2024-01-15`) are normalized to midnight UTC (`2024-01-15T00:00:00.000Z`) before insert.

---

## Load Test Evidence

The system was **verified end-to-end** with a **10,000-row CSV** (`orders-10k.csv`) via Postman against local PostgreSQL shards and GCS.

### How to reproduce

```bash
# Terminal 1 — start the API
npm start

# Terminal 2 — generate CSV (if needed) and run load test
npm run generate:csv
npm run load-test
```

Or upload `sample-data/orders-10k.csv` via Postman: `POST /upload-orders`, form field `file`.

`scripts/generate-orders-csv.mjs` creates rows with unique UUIDs, 2,000 distinct `customer_id` values (exercising both shards), and ISO 8601 `TIMESTAMPTZ` values.

### Verified results (10,000 rows — local PostgreSQL + GCS)

| Metric | Result |
|--------|--------|
| **Total rows processed** | 10,000 |
| **Processing time** | **26,830 ms** (~27 s, idempotent re-upload via Postman) |
| **Batch count** | **20 batches** × 500 rows |
| **HTTP status** | 200 OK |
| **GCS upload** | Succeeded — new object per request |
| **Memory profile** | Stable — busboy + async `teeStream()`; no full-file RAM buffer |
| **Insert strategy** | Bulk `INSERT` per shard per batch (`pg-format`); not row-by-row |
| **Idempotency** | Re-upload: `inserted: 0`, `skipped: 10000`, `insertErrorCount: 0` |
| **First upload** | `inserted: 10000`, `skipped: 0` (expected on initial ingest) |

**Throughput:** ~373 rows/second (10,000 rows ÷ 26.8 s) on re-upload with duplicate detection — includes GCS archival, CSV validation, 20 shard-routed batch transactions, and network I/O.

### Why memory stays stable

- Incoming bytes are processed as **chunks** via busboy (not buffered as a whole file).
- CSV rows are validated **one at a time** via `csv-parser`.
- Only the current **500-row batch** is held in memory before shard split + DB flush.
- Parser **pauses** during batch flush (backpressure), preventing unbounded queue growth.
- `teeStream()` uses **async iteration** with per-branch `drain` so GCS and CSV branches stay in sync on large files.

### Example `[upload-orders]` log sequence (10k re-upload)

```
[upload-orders] [upload-start] file received {"filename":"orders-10k.csv","mimeType":"text/csv"}
[upload-orders] [upload-csv] parsing started
[upload-orders] [upload-gcs] upload started {"objectName":"orders-uploads/..."}
[upload-orders] [upload-batch] batch 1 flushed {"batchNumber":1,"rowCount":500,"inserted":0,"skipped":500}
[upload-orders] [upload-batch] batch 2 flushed {"batchNumber":2,"rowCount":500,"inserted":0,"skipped":500}
...
[upload-orders] [upload-batch] batch 20 flushed {"batchNumber":20,"rowCount":500,"inserted":0,"skipped":500}
[upload-orders] [upload-gcs] upload completed {"gcsObject":"gs://sachin-orders-bucket-84729/orders-uploads/..."}
[upload-orders] [upload-complete] processing finished {"totalRows":10000,"inserted":0,"skipped":10000,"malformedCount":0,"durationMs":26830}
```

---

## Design Trade-offs

### True streaming vs. buffering the entire file

- **busboy** parses the incoming HTTP request as a live stream. Each multipart chunk is forwarded immediately — nothing waits for the full upload to finish before processing begins.
- **`teeStream()`** forks each chunk to GCS and `csv-parser` using async iteration with independent per-branch backpressure. This prevents `Premature close` when CSV parsing pauses during DB batch flushes on large files.
- **csv-parser** processes rows one at a time. Combined with 500-row insert batches, memory usage scales with batch size, not file size.
- **Why not `multer.memoryStorage()`?** It loads the entire upload into a single `Buffer` before any processing starts, which violates the streaming constraint and can exhaust heap on large files.
- **Why not load all rows into an array?** A 1M-row file would exhaust heap regardless of how the bytes arrive. Streaming + batching keeps ingest predictable.

### busboy vs. multer disk storage

- **busboy (chosen):** Zero disk I/O, lower latency, and a single code path from socket → GCS + parser. Slightly more manual stream wiring.
- **multer diskStorage (alternative):** Writes to a temp file first, then `fs.createReadStream()` for processing. Simpler tee logic but adds disk wear and cleanup overhead. Viable when files exceed available RAM even with streaming.

### Raw SQL (`pg` + `pg-format`) vs. an ORM

- Bulk `INSERT INTO ... VALUES (...), (...), ...` via `pg-format` is significantly faster than ORM row-by-row inserts.
- Explicit `BEGIN` / `COMMIT` per shard batch gives atomicity without ORM transaction overhead.
- Full control over shard routing logic — ORMs typically assume a single database.

### Scatter-gather for `GET /orders/:orderId`

- **Pro:** Works without a global index or coordinator; no schema change needed.
- **Con:** Every lookup hits two databases. Acceptable for low-frequency ID lookups; for high QPS, add a routing cache or store `shard_id` in a lightweight lookup table.

### Deterministic hash sharding

- **Pro:** Simple, stateless routing; no shard map service required.
- **Con:** Re-sharding (adding shard 2+) requires data migration. Production systems often use consistent hashing or a shard registry for elasticity.

### Idempotent bulk inserts

- Bulk inserts use `INSERT ... ON CONFLICT (order_id) DO NOTHING` so re-uploading the same CSV does not raise primary-key errors.
- `result.rowCount` from PostgreSQL reports how many rows were actually inserted; `duplicatesSkipped = batchSize - rowCount` per shard.
- Sharding is unchanged: routing still uses `getShardIndex(customer_id)` before insert; `ON CONFLICT` is evaluated per shard database.
- GCS archival is **not** deduplicated — each request writes a new object under `orders-uploads/<timestamp>-<filename>`.

### Graceful malformed-row handling

- Bad rows are collected in the API response (`malformedRows`) **and** appended to `logs/malformed-orders.csv` on disk.
- CSV columns in the log file: `order_id`, `reason`, `raw_row`, `timestamp`.
- Upload continues for all valid rows; malformed rows do not increment `skipped` (duplicates only).

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---------|--------------|-----|
| `ECONNREFUSED` on startup queries | PostgreSQL not running or wrong port | Start Postgres; verify `.env` |
| `password authentication failed` | Wrong credentials | Update `SHARD_*_PASSWORD` in `.env` |
| `relation "orders" does not exist` | Schema not applied | Run `schema.sql` on both databases |
| GCS `403 Forbidden` | ADC not configured or no bucket access | Run `gcloud auth application-default login` |
| `GCS_BUCKET_NAME is not configured` | Missing env var | Set in `.env` |
| All rows in `malformedRows` | CSV header mismatch or bad UUIDs | Check `malformedRows` in response (not `skipped`) |
| `inserted: 0`, `skipped: 3` on re-upload | Expected idempotent behavior | No action needed — duplicates were skipped correctly |
| `duplicate key violates orders_pkey` in `insertErrors` | Server running old code without `ON CONFLICT` | Restart with `npm start`; confirm `routes.js` contains `ON CONFLICT (order_id) DO NOTHING` |
| `Only CSV files are allowed` | Non-`.csv` extension uploaded | Rename or convert the file |
| `File too large` / busboy limit error | Upload exceeds 50 MB | Raise `MAX_FILE_SIZE` in `routes.js` or split the file |
| Upload hangs or stalls | GCS or DB backpressure | Check GCS connectivity and shard DB health; backpressure is intentional |
| `Premature close` on upload | Old `teeStream` closed GCS branch early | Fixed — use current `routes.js` with async `teeStream()`; restart server |

---

## Implementation Summary

This project implements the Backend Engineering Assessment requirements as follows:

| Area | Implementation |
|------|----------------|
| **File upload** | `POST /upload-orders` — CSV via `multipart/form-data` field `file` |
| **GCS archival** | `@google-cloud/storage` with Application Default Credentials (no key files) |
| **Streaming ingest** | `busboy` + `teeStream()` — chunk-by-chunk to GCS and `csv-parser`; no full-file RAM buffer |
| **Validation** | Per-row checks for `order_id`, `customer_id`, `order_date`, `order_amount`, `status` |
| **Malformed rows** | Returned in API + persisted to `logs/malformed-orders.csv` |
| **PostgreSQL** | Raw SQL via `pg` + `pg-format`; `order_date` as `TIMESTAMPTZ` |
| **Sharding** | Application-level — two databases, djb2 hash on `customer_id`, `getShardPool()` routing |
| **Batch inserts** | 500-row batches, per-shard `BEGIN` / bulk `INSERT` / `COMMIT` |
| **Idempotency** | `ON CONFLICT (order_id) DO NOTHING` — safe re-uploads |
| **Bonus APIs** | `GET /orders/:orderId` (scatter-gather), `GET /orders?customerId=` (shard-routed) |
| **Health check** | `GET /health` |
| **Config** | `.env` for shard connections and bucket name; `.env.example` provided |
| **Load tested** | 10,000 rows verified — 26.8 s, 20 batches, idempotent re-upload (Postman) |

---

## Project Structure

```
Backend_solution/
├── app.js                  # Express entry point, graceful shutdown
├── db.js                   # Shard pools + djb2 getShardPool()
├── routes.js               # busboy upload tee, logging, CSV batching, endpoints
├── schema.sql              # DDL — order_date TIMESTAMPTZ (run on both shards)
├── schema-migration.sql    # ALTER DATE → TIMESTAMPTZ for existing databases
├── scripts/
│   ├── generate-orders-csv.mjs   # 10k-row CSV generator
│   └── load-test.mjs             # POST /upload-orders benchmark
├── logs/                   # malformed-orders.csv (gitignored, created at runtime)
├── package.json
├── .env.example
└── README.md
```

### Key functions in `routes.js`

| Function | Role |
|----------|------|
| `uploadLog(event, message, meta)` | Structured `[upload-orders] [event]` logging |
| `persistMalformedRows(rows)` | Appends validation failures to `logs/malformed-orders.csv` |
| `parseOrderDate(value)` | Normalizes ISO 8601 / date-only strings to `TIMESTAMPTZ` |
| `teeStream(source, ctx)` | Async chunk tee to GCS + csv-parser with per-branch drain (no premature close) |
| `handleStreamingUpload(req)` | Wires busboy → tee → concurrent GCS upload and CSV processing |
| `processCsvStream(stream, ctx)` | Row-by-row validation, 500-row batching, parser backpressure during DB flush |
| `flushBatch(batch, stats, ctx)` | Splits by `getShardIndex(customer_id)`, inserts per shard, logs batch stats |
| `bulkInsertOnShard(pool, rows)` | Atomic `BEGIN` / bulk `INSERT` / `ON CONFLICT DO NOTHING` / `COMMIT` |

### Structured server logging

All upload logs use the prefix `[upload-orders]`:

| Event | Example |
|-------|---------|
| `[upload-start]` | File received — filename, mimeType |
| `[upload-gcs]` | GCS upload started / completed with `gs://` path |
| `[upload-csv]` | CSV parsing started; malformed rows persisted |
| `[upload-batch]` | Batch N flushed — inserted + skipped (duplicates) counts |
| `[upload-complete]` | Final summary — totalRows, inserted, skipped, malformedCount, durationMs |
| `[upload-error]` | Fatal upload failure |
