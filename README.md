# Orders Ingestion Service

A Node.js service that accepts an orders CSV, stores it in **Google Cloud Storage** using **Application Default Credentials**, then streams, validates, and batch-inserts the rows into **application-level sharded PostgreSQL**.

```
                     ┌───────────────────────────── POST /upload-orders ─────────────────────────────┐
                     │                                                                                │
 client ──multipart──▶ busboy ──stream──▶ GCS object  (gs://bucket/orders/YYYY/MM/DD/<uploadId>/…)    │
                     │                        │                                                       │
                     │                        ▼ stream that exact generation back                     │
                     │                  csv-parse ──▶ validate ──┬─ invalid ─▶ log + <obj>.rejects.ndjson
                     │                                           │
                     │                                           ▼ valid
                     │                               shard router: md5(customer_id) % 64 → logical shard
                     │                                           │   logical shard → physical DB
                     │                     ┌─────────────────────┼─────────────────────┐
                     │                     ▼                     ▼                     ▼
                     │               shard 0 (BEGIN)       shard 1 (BEGIN)       shard 2 (BEGIN)
                     │               batch INSERT ×N       batch INSERT ×N       batch INSERT ×N
                     │                     └──────── COMMIT all  /  ROLLBACK all ──────┘
                     └────────────────────────────────────────────────────────────────────────────────┘
```

Neither the upload nor the processing loads the file into memory. A 10,000-row file is processed in about 1.3 s locally, in about 12 multi-row INSERTs.

---

## 1. Setup and run

**Prerequisites:** Node.js 20+, PostgreSQL 14+, the `gcloud` CLI, and a GCS bucket you can write to.

```bash
npm install
cp .env.example .env            # then edit GCS_BUCKET and SHARD_DATABASE_URLS
```

**Create the shard databases.** For local development, all shards can be databases on one server. In production, each would be its own instance.

```bash
createdb orders_shard_0
createdb orders_shard_1
createdb orders_shard_2
npm run migrate                 # applies db/schema.sql to every shard in SHARD_DATABASE_URLS
```

**Authenticate to Google Cloud** (see §2), then start the server:

```bash
npm start                       # or: npm run dev   (watch mode + pretty logs)
```

**Generate a sample file and upload it:**

```bash
npm run -s generate:orders -- 10000 1 > orders.csv     # 10k rows, ~1% deliberately invalid
curl -F "file=@orders.csv" http://localhost:3000/upload-orders
```

### CSV format

```csv
order_id,customer_id,order_date,order_amount,status
3f1c2b9e-1111-4222-8333-444455556666,CUST-00042,2025-03-14T09:26:53Z,149.99,shipped
```

| Column | Rule |
|---|---|
| `order_id` | UUID |
| `customer_id` | non-empty, ≤ 64 chars (the **shard key**) |
| `order_date` | ISO-8601 date or timestamp. A value without an offset is read as UTC. Impossible dates such as `2024-02-30` are rejected. |
| `order_amount` | non-negative decimal with ≤ 2 decimal places. The header `order_amout`, as spelled in the spec, is also accepted. |
| `status` | one of `pending, processing, shipped, delivered, cancelled, refunded` (case-insensitive) |

Headers are case-insensitive and may be in any order. Extra columns are ignored.

---

## 2. Google Cloud: Application Default Credentials

The code contains no credentials and reads no key file. [`src/services/storage.js`](src/services/storage.js) calls `new Storage()` with no arguments, and the Google client library looks up credentials through the standard ADC chain:

| Environment | How ADC resolves | What you do |
|---|---|---|
| Local dev | `~/.config/gcloud/application_default_credentials.json` (your user identity) | `gcloud auth application-default login` |
| Cloud Run / GCE | Metadata server → the service's attached service account | Attach a service account to the service |
| GKE | Workload Identity → the mapped Google service account | Bind the KSA to a GSA |

Grant the identity the smallest role it needs on the bucket. `roles/storage.objectCreator` and `roles/storage.objectViewer` on that one bucket are enough. For example:

```bash
gcloud auth application-default login
gcloud storage buckets add-iam-policy-binding gs://YOUR_BUCKET \
  --member="user:you@example.com" --role="roles/storage.objectCreator"
gcloud storage buckets add-iam-policy-binding gs://YOUR_BUCKET \
  --member="user:you@example.com" --role="roles/storage.objectViewer"
```

If ADC cannot work out the project, set `GOOGLE_CLOUD_PROJECT`. `.gitignore` blocks common key-file names as a backstop.

---

## 3. Sharding strategy

**Approach:** application-level sharding across several PostgreSQL databases. The application routes each row itself, with no database extension involved.

**Shard key:** `customer_id`, hashed.

### Two-level routing

```
customer_id ──md5──▶ first 4 bytes as uint32 ──% 64──▶ logical shard (0‥63) ──range map──▶ physical shard (0‥P-1)
```

1. **Logical shards (fixed, 64).** `md5(customer_id) % LOGICAL_SHARDS`. A row's logical shard never changes, and it is stored on the row in the `logical_shard` column.
2. **Physical shards (the databases).** Each database owns a contiguous range of logical shards: `physical = floor(logical × P / 64)`. With 3 databases, shard 0 owns logical shards 0–21, shard 1 owns 22–42, and shard 2 owns 43–63.

The code is in [`src/db/shardRouter.js`](src/db/shardRouter.js).

### Why `customer_id`

- **Locality.** All of a customer's orders live on one shard, so the main read pattern ("orders for customer X") goes to one shard and never fans out. The index `(customer_id, order_date DESC)` serves that query within the shard.
- **Even spread.** Hashing spreads customers uniformly. Plain `customer_id` ranges would follow ID allocation patterns instead.
- **Rejected alternatives.**
  - *Hash of `order_id`* spreads data perfectly, but every customer-level query would have to fan out to all shards.
  - *Time-based (`order_date`)* sends all current writes to the newest shard, creating a write hot spot. It also splits a customer's history across shards.

### Why the logical-shard layer

With plain `hash % N` routing, going from 3 to 4 databases moves about 75% of rows, and every row must be re-hashed. With 64 fixed logical shards, scaling out means **moving whole logical shards**:

1. Copy `WHERE logical_shard IN (…)` from the old database to the new one. This query is indexed.
2. Switch the routing map.
3. Delete the moved rows from the source.

No row is ever re-hashed, and any one move is bounded and resumable. 64 logical shards allow growth to 64 databases. That number must be chosen up front and never changed.

### Verifying placement

md5 is used for its stability, not for security. It gives the same result in every language and in PostgreSQL itself, so placement can be audited in SQL:

```sql
-- run on each shard: both counts must be 0
SELECT count(*) FILTER (WHERE logical_shard <> ('x'||substr(md5(customer_id),1,8))::bit(32)::bigint % 64) AS wrong_hash,
       count(*) FILTER (WHERE floor(logical_shard * 3 / 64.0) <> :this_shard)                          AS wrong_physical
FROM orders;
```

I ran this check against a 10k-row load: 0 mismatches, and every customer was present on exactly one shard.

---

## 4. Schema

See [`db/schema.sql`](db/schema.sql). The same schema is applied to every shard.

| Column | Type | Why |
|---|---|---|
| `order_id` | `uuid` PK | 16 bytes, versus about 37 as text. The PK makes re-inserts no-ops. |
| `customer_id` | `text` | Shard key. Bounded by a CHECK to 1–64 chars. |
| `order_date` | `timestamptz` | An absolute instant, independent of the server timezone. |
| `order_amount` | `numeric(14,2)` | Exact decimal arithmetic. Never stored or handled as a float, including in Node, where amounts stay strings end to end. |
| `status` | `text` + CHECK | An enum-like constraint that is easier to evolve than a PG `ENUM`, which needs `ALTER TYPE`. |
| `logical_shard` | `smallint` | Supports rebalancing (§3). |
| `upload_id` | `uuid` | Lineage: which GCS object a row came from. |
| `ingested_at` | `timestamptz` | Audit. |

**Indexes.** Each one has to justify its cost on high-volume inserts:

- `PRIMARY KEY (order_id)`: uniqueness and point lookups.
- `(customer_id, order_date DESC)`: the main read path, "a customer's recent orders".
- `BRIN (order_date)`: time-range scans for reporting. BRIN is a few KB and almost free to maintain on append-mostly data. A B-tree would cost more on every insert.
- `(logical_shard)`: makes rebalancing moves selective.

---

## 5. Design decisions and trade-offs

### Upload to GCS first, then process from GCS

The request body is streamed straight into GCS. Processing then streams **that exact object generation** back. I chose this over teeing the upload into the parser because:

- GCS is the **system of record**. Every row in the database comes from an object that is durably stored, and `upload_id` traces each row back to that object.
- A file whose processing fails is not lost. It is already in GCS and can be processed again.
- Processing is decoupled from the HTTP body. Moving it to a background worker later only changes who calls `ingestCsv()`.

The cost is reading the file a second time. For files of this size that is a few hundred milliseconds, and the extra traffic stays within GCP.

The object is written with `ifGenerationMatch: 0`, which refuses to overwrite an existing object, and with CRC32C validation in both directions.

### Streaming and backpressure

- **Upload.** `busboy` passes the multipart file part as a stream directly into the GCS write stream. Nothing is written to disk or buffered whole. `MAX_UPLOAD_BYTES` is enforced mid-stream and returns `413`.
- **Processing.** The pipeline is `GCS read stream → csv-parse → for await (…)`. While a batch INSERT is awaited, the loop pauses, the parser stops pulling, and the GCS stream pauses. Memory is bounded by `INSERT_BATCH_SIZE × shards` rows, whatever the file size.

### Batch inserts

Rows are buffered **per shard** and flushed every `INSERT_BATCH_SIZE` rows (default 1000) as one statement:

```sql
INSERT INTO orders (...) SELECT ... FROM unnest($1::uuid[], $2::text[], ...) ON CONFLICT (order_id) DO NOTHING
```

`unnest` over column arrays uses 7 bind parameters at any batch size. A `VALUES ($1,$2,…)` list would grow with the batch and run into PostgreSQL's 65,535-parameter limit. The insert is also a single statement to parse and plan.

`COPY` would be faster again. I did not use it because it cannot do `ON CONFLICT`, and at this volume the difference is milliseconds.

### Transactions and their limits across shards

Each upload opens **one transaction per shard it touches**. All batches for that shard go into it. At the end, every shard is committed. On any error (DB failure, malformed CSV, GCS read error), **every shard is rolled back**, so a failed upload normally leaves no partial data.

The honest limitation is that separate PostgreSQL databases cannot commit atomically together without two-phase commit (`PREPARE TRANSACTION`). If shard 1 commits and shard 2's `COMMIT` then fails, the data is partially written. The API reports this as `PARTIAL_COMMIT` and lists the shards that committed. The recovery is to **upload the same file again**: inserts are `ON CONFLICT DO NOTHING`, so rows already written are skipped and the missing ones are filled in. This failure window is narrow, since only the `COMMIT` statements themselves are exposed to it. Making it fully atomic with 2PC would require `max_prepared_transactions` and a recovery process for orphaned prepared transactions. That was out of scope.

Holding one connection per shard for an upload's duration (about a second here) is acceptable at this scale. Very large files would favor committing per batch, trading all-or-nothing behavior for shorter transactions.

### Validation and invalid rows

Validation in [`src/validation/order.js`](src/validation/order.js) is a pure function whose rules **mirror the table's CHECK constraints**. A row that passes validation therefore cannot violate a constraint and abort a whole shard transaction. Invalid rows are handled in three ways, and none of them fail the upload:

1. Each one is **logged** at `warn` level with its source line number and the reasons.
2. Each one is **stored separately** in GCS as `<object>.rejects.ndjson`, one JSON line per row: `{ line, errors, record }`. This report is streamed too and only created if at least one row is rejected.
3. The first `MAX_ERRORS_IN_RESPONSE` are **echoed** in the API response.

Problems with the file as a whole are reported as `422` with no rows written: missing required columns, broken CSV quoting, or an empty file.

### CSV rather than Excel

CSV can be parsed as a true stream, row by row. `.xlsx` is a ZIP archive, so it cannot be read row by row from a forward-only stream without extra buffering. That would undercut the requirement to stream rather than load the whole file.

### Other choices

- **Express 5.** Rejected async handlers reach the error middleware without wrapper boilerplate.
- **pino** for structured JSON logs. Every log line carries the `uploadId`, so one upload can be traced end to end, which matters on Cloud Logging.
- **NUMERIC type parser.** NUMERIC values from `pg` are kept as strings so money never passes through IEEE-754 floats.
- **Graceful shutdown.** On SIGTERM the server finishes in-flight uploads and then closes the shard pools.

---

## 6. API

### `POST /upload-orders`

`multipart/form-data` with the CSV in the field **`file`**.

**`201 Created`:**

```json
{
  "uploadId": "bddbf7c9-00dd-47af-968a-a7feb0d83582",
  "status": "completed_with_errors",
  "file": { "uri": "gs://my-bucket/orders/2026/12/04/bddbf7c9-.../orders.csv", "bytes": 798411 },
  "rows": { "total": 10000, "valid": 9901, "rejected": 99, "inserted": 9901, "duplicatesSkipped": 0 },
  "shards": [
    { "shard": 0, "received": 3559, "inserted": 3559, "duplicates": 0, "batches": 4 },
    { "shard": 1, "received": 3051, "inserted": 3051, "duplicates": 0, "batches": 4 },
    { "shard": 2, "received": 3291, "inserted": 3291, "duplicates": 0, "batches": 4 }
  ],
  "rejectedRowsReport": "gs://my-bucket/orders/2026/12/04/bddbf7c9-.../orders.csv.rejects.ndjson",
  "sampleErrors": [{ "line": 212, "errors": ["order_date must be an ISO-8601 date/timestamp"] }],
  "timingsMs": { "upload": 640, "processing": 1316 }
}
```

`status` is `completed` when every row was valid, and `completed_with_errors` when some rows were rejected.

**Errors** are returned as `{ "error": { "code", "message", "details" } }`:

| Status | Code | When |
|---|---|---|
| 400 | `INVALID_CONTENT_TYPE` / `FILE_REQUIRED` / `MALFORMED_MULTIPART` | The request is malformed |
| 413 | `FILE_TOO_LARGE` | The file is larger than `MAX_UPLOAD_BYTES` |
| 415 | `UNSUPPORTED_FILE_TYPE` | The file is not a `.csv` |
| 422 | `INVALID_HEADER` / `CSV_PARSE_ERROR` / `EMPTY_FILE` | The file is unusable. It is stored, but no rows are written. |
| 502 | `STORAGE_UPLOAD_FAILED` | The GCS write failed, for example because of ADC or permissions |
| 500 | `PROCESSING_FAILED` | A database or GCS read error during processing. All shards were rolled back. |
| 500 | `PARTIAL_COMMIT` | See §5. Uploading the same file again is safe. |

For processing errors (`422` and `500`), `details` includes `uploadId` and the GCS `file` URI so a failure can be traced to its stored object.

### Logging

The logs are JSON lines, and every one carries the `uploadId`. The main events are:

- `upload started`
- `upload finished`, with the URI, bytes and ms
- `processing started`
- `processing progress`, every 2,000 rows
- `rejected record`, with the line number and errors
- `processing finished`, with row counts, a per-shard breakdown and timings

Failures are logged as `GCS upload failed`, `processing failed; all shard transactions rolled back`, or `commit failed after some shards committed`.

---

## 7. Testing locally

The `orders_shard_*` databases and `npm run migrate` from §1 are needed in both options below.

**Option A: no Google account (GCS emulator).** Start Docker Desktop, then:

```bash
docker run -d --name fake-gcs -p 4443:4443 fsouza/fake-gcs-server -scheme http -external-url http://localhost:4443
curl -X POST "http://localhost:4443/storage/v1/b?project=local-dev" -H 'content-type: application/json' -d '{"name":"orders-local"}'
```

Add these lines to `.env`:

```
GCS_BUCKET=orders-local
STORAGE_EMULATOR_HOST=http://localhost:4443
GOOGLE_CLOUD_PROJECT=local-dev
```

The Google client library sends requests to `STORAGE_EMULATOR_HOST` and skips authentication when that variable is set. No code changes are needed.

**Option B: a real bucket.** Run `gcloud auth application-default login` and set `GCS_BUCKET` and `GOOGLE_CLOUD_PROJECT` in `.env`.

**Then:**

```bash
npm run dev
npm run -s generate:orders -- 10000 1 > orders.csv
curl -s -F "file=@orders.csv" http://localhost:3000/upload-orders | python3 -m json.tool

# rows per shard
for i in 0 1 2; do psql -d orders_shard_$i -Atc "select 'shard $i', count(*) from orders"; done
```

To check that every row is on the correct shard, run the SQL in §3.

## 8. Project structure

```
src/
  server.js                    process entry: listen, graceful shutdown
  app.js                       express app, 404 + error middleware
  config/index.js              env parsing and validation (fails fast on startup)
  routes/orders.js             POST /upload-orders
  services/
    uploadService.js           the two steps: 1) save file to GCS  2) import rows from GCS
    orderIngestion.js          stream CSV → validate → writer (no HTTP or GCS knowledge)
    rejectedRowsReport.js      logs invalid rows and writes them to <file>.rejects.ndjson in GCS
    storage.js                 GCS client (ADC), stream upload/download
  db/
    shardRouter.js             customer_id → logical → physical shard
    shardedOrderWriter.js      per-shard buffers, batch INSERT, per-shard transactions
    pools.js                   one pg Pool per physical shard
  validation/order.js          pure row validation and normalization
  lib/                         logger, AppError, multipart.js (streams one uploaded file)
db/schema.sql                  table, constraints, indexes (applied to every shard)
scripts/migrate.js             apply schema to all shards
scripts/generate-orders.js     sample data generator (with optional invalid rows)
.env.example
```

The layers depend in one direction only: **route → service → (storage | ingestion → validation | db)**. The ingestion core takes any `Readable`, so the same code could run from a CLI or a worker.

## 9. Configuration

All settings are environment variables. See [`.env.example`](.env.example).

| Variable | Default | Purpose |
|---|---|---|
| `GCS_BUCKET` | (required) | Target bucket |
| `GCS_PREFIX` | `orders` | Prefix for object names |
| `SHARD_DATABASE_URLS` | (required) | Comma-separated. The position in the list is the physical shard number. |
| `LOGICAL_SHARDS` | `64` | Fixed. Never change it after data has been written. |
| `INSERT_BATCH_SIZE` | `1000` | Rows per INSERT, per shard |
| `DB_POOL_SIZE` | `10` | Connections per shard pool |
| `MAX_UPLOAD_BYTES` | `52428800` | 50 MiB |
| `MAX_ERRORS_IN_RESPONSE` | `50` | Number of sample errors in the response |
| `PORT`, `LOG_LEVEL` | `3000`, `info` | |
