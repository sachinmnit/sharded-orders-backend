import { Router } from 'express';
import Busboy from 'busboy';
import { PassThrough } from 'stream';
import { pipeline } from 'stream/promises';
import { once } from 'events';
import { appendFile, access, mkdir } from 'fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';
import csv from 'csv-parser';
import format from 'pg-format';
import { Storage } from '@google-cloud/storage';
import { validate as validateUuid } from 'uuid';
import { getShardPool, getShardIndex, shardPools } from './db.js';

const router = Router();
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const LOGS_DIR = path.join(__dirname, 'logs');
const MALFORMED_LOG = path.join(LOGS_DIR, 'malformed-orders.csv');
const LOG_PREFIX = '[upload-orders]';

const BATCH_SIZE = 500;
const MAX_FILE_SIZE = 50 * 1024 * 1024; // 50 MB
const REQUIRED_FIELDS = ['order_id', 'customer_id', 'order_date', 'order_amount', 'status'];

const storage = new Storage();

function uploadLog(event, message, meta = {}) {
  const metaStr = Object.keys(meta).length > 0 ? ` ${JSON.stringify(meta)}` : '';
  console.log(`${LOG_PREFIX} [${event}] ${message}${metaStr}`);
}

async function persistMalformedRows(rows) {
  if (rows.length === 0) return;

  await mkdir(LOGS_DIR, { recursive: true });

  let needsHeader = true;
  try {
    await access(MALFORMED_LOG);
    needsHeader = false;
  } catch {
    // no log file yet
  }

  const lines = rows.map((entry) => {
    const orderId =
      entry.raw?.order_id ?? entry.raw?.ORDER_ID ?? entry.raw?.Order_Id ?? '';
    const reason = String(entry.error).replace(/"/g, '""');
    const rawRow = JSON.stringify(entry.raw).replace(/"/g, '""');
    const timestamp = new Date().toISOString();
    return `"${orderId}","${reason}","${rawRow}","${timestamp}"`;
  });

  if (needsHeader) {
    lines.unshift('"order_id","reason","raw_row","timestamp"');
  }

  await appendFile(MALFORMED_LOG, `${lines.join('\n')}\n`, 'utf8');
  uploadLog('upload-csv', 'malformed rows persisted', {
    count: rows.length,
    path: MALFORMED_LOG,
  });
}

// split one stream into gcs + csv branches
function teeStream(source, uploadContext) {
  const gcsBranch = new PassThrough({ highWaterMark: 1024 * 1024 });
  const csvBranch = new PassThrough({ highWaterMark: 1024 * 1024 });

  const forward = async () => {
    try {
      for await (const chunk of source) {
        if (uploadContext) uploadContext.bytesReceived += chunk.length;

        if (!gcsBranch.write(chunk)) {
          await once(gcsBranch, 'drain');
        }
        if (!csvBranch.write(chunk)) {
          await once(csvBranch, 'drain');
        }
      }
      gcsBranch.end();
      csvBranch.end();
    } catch (err) {
      gcsBranch.destroy(err);
      csvBranch.destroy(err);
    }
  };

  // let consumers attach before we start pushing chunks
  setImmediate(forward);

  return [gcsBranch, csvBranch];
}

// busboy reads multipart straight from req — no full-file buffer
function handleStreamingUpload(req) {
  return new Promise((resolve, reject) => {
    const bucketName = process.env.GCS_BUCKET_NAME;
    if (!bucketName) {
      const err = new Error('GCS_BUCKET_NAME is not configured');
      err.status = 500;
      return reject(err);
    }

    const busboy = Busboy({
      headers: req.headers,
      limits: { files: 1, fileSize: MAX_FILE_SIZE },
    });

    let fileHandled = false;
    let gcsUploadPromise = null;
    let csvProcessPromise = null;
    let objectName = null;
    const uploadContext = {
      startTime: Date.now(),
      filename: null,
      bytesReceived: 0,
      batchNumber: 0,
    };

    busboy.on('file', (fieldname, fileStream, info) => {
      if (fieldname !== 'file') {
        fileStream.resume();
        return;
      }

      if (fileHandled) {
        fileStream.resume();
        return;
      }
      fileHandled = true;

      const { filename, mimeType } = info;
      uploadContext.filename = filename;

      if (!filename?.toLowerCase().endsWith('.csv')) {
        fileStream.resume();
        const err = new Error('Only CSV files are allowed');
        err.status = 400;
        return reject(err);
      }

      uploadLog('upload-start', 'file received', {
        filename,
        mimeType: mimeType || 'text/csv',
      });

      const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
      objectName = `orders-uploads/${timestamp}-${filename}`;

      const [gcsStream, csvStream] = teeStream(fileStream, uploadContext);

      const bucket = storage.bucket(bucketName);
      const gcsWriteStream = bucket.file(objectName).createWriteStream({
        metadata: { contentType: mimeType || 'text/csv' },
        resumable: false,
      });

      // csv side needs to be listening before gcs drains the tee
      uploadLog('upload-csv', 'parsing started');
      csvProcessPromise = processCsvStream(csvStream, uploadContext);

      uploadLog('upload-gcs', 'upload started', { objectName });
      gcsUploadPromise = pipeline(gcsStream, gcsWriteStream)
        .then(() => {
          uploadLog('upload-gcs', 'upload completed', {
            gcsObject: `gs://${bucketName}/${objectName}`,
          });
        })
        .catch((err) => {
          console.error(`${LOG_PREFIX} [upload-gcs] upload failed:`, err.message);
          throw err;
        });
    });

    busboy.on('finish', () => {
      if (!fileHandled) {
        const err = new Error('No file uploaded. Use form field name "file".');
        err.status = 400;
        return reject(err);
      }

      Promise.all([csvProcessPromise, gcsUploadPromise])
        .then(([stats]) => resolve({ stats, objectName, bucketName, uploadContext }))
        .catch(reject);
    });

    busboy.on('error', reject);
    req.on('error', reject);
    req.pipe(busboy);
  });
}

// accepts 2024-01-15 or full ISO timestamps
function parseOrderDate(value) {
  if (!value || typeof value !== 'string') return null;
  const trimmed = value.trim();
  if (!/^\d{4}-\d{2}-\d{2}/.test(trimmed)) return null;
  const parsed = Date.parse(trimmed);
  if (Number.isNaN(parsed)) return null;
  return new Date(parsed).toISOString();
}

function isValidAmount(value) {
  if (value === null || value === undefined || value === '') return false;
  const num = Number(value);
  return Number.isFinite(num) && num >= 0;
}

function isValidStatus(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

function isValidCustomerId(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

function validateRow(rawRow, lineNumber) {
  const row = {};
  for (const [key, val] of Object.entries(rawRow)) {
    row[key.trim().toLowerCase()] = typeof val === 'string' ? val.trim() : val;
  }

  const missing = REQUIRED_FIELDS.filter((f) => row[f] === undefined || row[f] === '');
  if (missing.length > 0) {
    return {
      valid: false,
      error: `Line ${lineNumber}: missing required field(s): ${missing.join(', ')}`,
      raw: rawRow,
    };
  }

  if (!validateUuid(row.order_id)) {
    return { valid: false, error: `Line ${lineNumber}: invalid order_id UUID`, raw: rawRow };
  }
  if (!isValidCustomerId(row.customer_id)) {
    return { valid: false, error: `Line ${lineNumber}: invalid customer_id`, raw: rawRow };
  }
  const orderDate = parseOrderDate(row.order_date);
  if (!orderDate) {
    return { valid: false, error: `Line ${lineNumber}: invalid order_date`, raw: rawRow };
  }
  if (!isValidAmount(row.order_amount)) {
    return { valid: false, error: `Line ${lineNumber}: invalid order_amount`, raw: rawRow };
  }
  if (!isValidStatus(row.status)) {
    return { valid: false, error: `Line ${lineNumber}: invalid status`, raw: rawRow };
  }

  return {
    valid: true,
    row: {
      order_id: row.order_id,
      customer_id: row.customer_id,
      order_date: orderDate,
      order_amount: Number(row.order_amount),
      status: row.status,
    },
  };
}

// bulk insert on one shard; skips duplicate order_ids
async function bulkInsertOnShard(pool, rows) {
  if (rows.length === 0) return { inserted: 0, duplicatesSkipped: 0 };

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const tuples = rows.map((r) => [
      r.order_id,
      r.customer_id,
      r.order_date,
      r.order_amount,
      r.status,
    ]);

    const sql = format(
      `INSERT INTO orders (order_id, customer_id, order_date, order_amount, status)
       VALUES %L
       ON CONFLICT (order_id) DO NOTHING`,
      tuples,
    );

    const result = await client.query(sql);
    await client.query('COMMIT');

    const inserted = result.rowCount ?? 0;
    const duplicatesSkipped = rows.length - inserted;

    return { inserted, duplicatesSkipped };
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

// route batch rows to the right shard(s) and insert
async function flushBatch(batch, stats, uploadContext) {
  uploadContext.batchNumber += 1;
  const batchNum = uploadContext.batchNumber;
  const insertedBefore = stats.inserted;
  const skippedBefore = stats.skipped;

  const byShard = [[], []];
  for (const row of batch) {
    byShard[getShardIndex(row.customer_id)].push(row);
  }

  const insertResults = await Promise.all(
    byShard.map(async (rows, shardIdx) => {
      if (rows.length === 0) return { inserted: 0, duplicatesSkipped: 0 };
      try {
        return await bulkInsertOnShard(shardPools[shardIdx], rows);
      } catch (err) {
        console.error(`${LOG_PREFIX} [upload-batch] shard-${shardIdx} failed:`, err.message);
        stats.insertErrors.push({
          shard: shardIdx,
          count: rows.length,
          message: err.message,
        });
        return { inserted: 0, duplicatesSkipped: 0 };
      }
    }),
  );

  stats.inserted += insertResults.reduce((sum, r) => sum + r.inserted, 0);
  stats.skipped += insertResults.reduce((sum, r) => sum + r.duplicatesSkipped, 0);

  uploadLog('upload-batch', `batch ${batchNum} flushed`, {
    batchNumber: batchNum,
    rowCount: batch.length,
    inserted: stats.inserted - insertedBefore,
    skipped: stats.skipped - skippedBefore,
  });
}

function processCsvStream(readableStream, uploadContext) {
  return new Promise((resolve, reject) => {
    const stats = {
      totalRows: 0,
      inserted: 0,
      skipped: 0, // duplicates from ON CONFLICT
      malformedRows: [],
      insertErrors: [],
    };

    let lineNumber = 1;
    let batch = [];
    let flushPromise = Promise.resolve();

    const parser = readableStream.pipe(
      csv({
        mapHeaders: ({ header }) => header.trim().toLowerCase(),
        skipLines: 0,
      }),
    );

    parser.on('data', (rawRow) => {
      lineNumber += 1;
      stats.totalRows += 1;

      const result = validateRow(rawRow, lineNumber);
      if (!result.valid) {
        stats.malformedRows.push({ line: lineNumber, error: result.error, raw: result.raw });
        return;
      }

      batch.push(result.row);

      if (batch.length >= BATCH_SIZE) {
        const toFlush = batch;
        batch = [];
        parser.pause();

        // wait for db flush before reading more rows
        flushPromise = flushPromise
          .then(() => flushBatch(toFlush, stats, uploadContext))
          .then(() => parser.resume())
          .catch((err) => {
            parser.destroy(err);
          });
      }
    });

    parser.on('end', () => {
      flushPromise
        .then(() => (batch.length > 0 ? flushBatch(batch, stats, uploadContext) : undefined))
        .then(() => resolve(stats))
        .catch(reject);
    });

    parser.on('error', reject);
    readableStream.on('error', reject);
  });
}

router.post('/upload-orders', (req, res) => {
  handleStreamingUpload(req)
    .then(async ({ stats, objectName, bucketName, uploadContext }) => {
      const durationMs = Date.now() - uploadContext.startTime;

      await persistMalformedRows(stats.malformedRows);

      uploadLog('upload-complete', 'processing finished', {
        filename: uploadContext.filename,
        bytesReceived: uploadContext.bytesReceived,
        totalRows: stats.totalRows,
        inserted: stats.inserted,
        skipped: stats.skipped,
        malformedCount: stats.malformedRows.length,
        durationMs,
      });

      res.status(200).json({
        message: 'Upload processed successfully',
        gcsObject: `gs://${bucketName}/${objectName}`,
        stats: {
          totalRows: stats.totalRows,
          inserted: stats.inserted,
          skipped: stats.skipped,
          malformedCount: stats.malformedRows.length,
          duplicateCount: stats.skipped,
          insertErrorCount: stats.insertErrors.length,
          durationMs,
          batchesProcessed: uploadContext.batchNumber,
        },
        malformedRows: stats.malformedRows,
        malformedLogPath: stats.malformedRows.length > 0 ? MALFORMED_LOG : null,
        insertErrors: stats.insertErrors,
      });
    })
    .catch((err) => {
      console.error(`${LOG_PREFIX} [upload-error] fatal error:`, err.message);
      const status = err.status ?? 500;
      res.status(status).json({
        error: status === 500 ? 'Failed to process upload' : err.message,
        message: err.message,
      });
    });
});

// order_id isn't the shard key — check both databases
router.get('/orders/:orderId', async (req, res) => {
  const { orderId } = req.params;

  if (!validateUuid(orderId)) {
    return res.status(400).json({ error: 'Invalid orderId format (expected UUID)' });
  }

  try {
    const results = await Promise.all(
      shardPools.map((pool) =>
        pool
          .query(
            `SELECT order_id, customer_id, order_date, order_amount, status, created_at
             FROM orders WHERE order_id = $1`,
            [orderId],
          )
          .then((r) => r.rows[0] ?? null)
          .catch((err) => {
            console.error('[scatter-gather] shard query failed:', err.message);
            return { _error: err.message };
          }),
      ),
    );

    const errors = results.filter((r) => r && r._error);
    if (errors.length === shardPools.length) {
      return res.status(503).json({
        error: 'All shard queries failed',
        details: errors.map((e) => e._error),
      });
    }

    const order = results.find((r) => r && !r._error);
    if (!order) {
      return res.status(404).json({ error: 'Order not found' });
    }

    return res.status(200).json(order);
  } catch (err) {
    console.error('[GET /orders/:orderId]', err);
    return res.status(500).json({ error: 'Internal server error', message: err.message });
  }
});

// customer_id is the shard key — single db lookup
router.get('/orders', async (req, res) => {
  const { customerId } = req.query;

  if (!customerId || typeof customerId !== 'string' || customerId.trim() === '') {
    return res.status(400).json({ error: 'Query parameter customerId is required' });
  }

  const normalizedCustomerId = customerId.trim();
  const pool = getShardPool(normalizedCustomerId);
  const shardIndex = getShardIndex(normalizedCustomerId);

  try {
    const { rows } = await pool.query(
      `SELECT order_id, customer_id, order_date, order_amount, status, created_at
       FROM orders
       WHERE customer_id = $1
       ORDER BY order_date DESC`,
      [normalizedCustomerId],
    );

    return res.status(200).json({
      shard: shardIndex,
      count: rows.length,
      orders: rows,
    });
  } catch (err) {
    console.error(`[GET /orders] shard-${shardIndex} query failed:`, err);
    return res.status(500).json({ error: 'Database query failed', message: err.message });
  }
});

export default router;
