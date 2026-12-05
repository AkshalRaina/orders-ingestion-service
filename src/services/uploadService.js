import { randomUUID } from 'node:crypto';
import config from '../config/index.js';
import logger from '../lib/logger.js';
import { AppError } from '../lib/errors.js';
import { receiveFile } from '../lib/multipart.js';
import { pools } from '../db/pools.js';
import { createShardRouter } from '../db/shardRouter.js';
import { ShardedOrderWriter } from '../db/shardedOrderWriter.js';
import { ingestCsv } from './orderIngestion.js';
import { RejectedRowsReport } from './rejectedRowsReport.js';
import * as storage from './storage.js';

const shardRouter = createShardRouter({
  logicalShards: config.db.logicalShards,
  physicalShards: pools.length,
});

// Browsers and operating systems send different MIME types for .csv files.
const CSV_MIME_TYPES = ['text/csv', 'application/csv', 'application/vnd.ms-excel', 'text/plain', 'application/octet-stream'];

/**
 * Handles POST /upload-orders:
 *   Step 1. Stream the uploaded file into Google Cloud Storage.
 *   Step 2. Stream it back from GCS, validate each row, and insert valid rows into their shards.
 */
export async function handleOrdersUpload(req) {
  const uploadId = randomUUID();
  const log = logger.child({ uploadId }); // every log line for this upload carries the uploadId

  const uploadStartedAt = Date.now();
  const file = await saveFileToGcs(req, uploadId, log);
  const uploadMs = Date.now() - uploadStartedAt;

  const processingStartedAt = Date.now();
  const result = await importOrdersFromGcs(file, uploadId, log);
  const processingMs = Date.now() - processingStartedAt;

  return {
    uploadId,
    status: result.rows.rejected > 0 ? 'completed_with_errors' : 'completed',
    file: { uri: file.uri, bytes: file.size },
    ...result,
    timingsMs: { upload: uploadMs, processing: processingMs },
  };
}

// ---------------------------------------------------------------------------------------------
// Step 1: upload to GCS
// ---------------------------------------------------------------------------------------------

async function saveFileToGcs(req, uploadId, log) {
  log.info('upload started');

  const options = { fieldName: 'file', maxFileBytes: config.upload.maxFileBytes };
  try {
    const file = await receiveFile(req, options, async (fileStream, { filename, mimeType }) => {
      if (!isCsv(filename, mimeType)) {
        fileStream.resume(); // discard the bytes
        throw new AppError(415, 'UNSUPPORTED_FILE_TYPE', 'Only .csv files are accepted');
      }
      const objectName = storage.objectNameFor(uploadId, filename);
      return storage.uploadStream(fileStream, objectName, {
        contentType: 'text/csv',
        metadata: { uploadId, originalFilename: filename },
      });
    });

    log.info({ uri: file.uri, bytes: file.size }, 'upload finished');
    return file;
  } catch (err) {
    if (err instanceof AppError) {
      log.warn({ code: err.code, message: err.message }, 'upload rejected');
      throw err;
    }
    log.error({ err }, 'GCS upload failed');
    throw new AppError(502, 'STORAGE_UPLOAD_FAILED', 'Failed to store file in Google Cloud Storage');
  }
}

function isCsv(filename = '', mimeType = '') {
  return filename.toLowerCase().endsWith('.csv') && CSV_MIME_TYPES.includes(mimeType);
}

// ---------------------------------------------------------------------------------------------
// Step 2: read from GCS → validate → insert into shards
// ---------------------------------------------------------------------------------------------

async function importOrdersFromGcs(file, uploadId, log) {
  log.info('processing started');

  const writer = new ShardedOrderWriter({
    pools,
    router: shardRouter,
    uploadId,
    batchSize: config.ingest.batchSize,
    log,
  });
  const rejectedRows = new RejectedRowsReport({
    objectName: `${file.objectName}.rejects.ndjson`,
    sampleSize: config.ingest.maxErrorsInResponse,
    log,
  });

  let counts;
  let inserts;
  try {
    counts = await ingestCsv({
      source: storage.readStream(file.objectName, file.generation),
      writer,
      onRejectedRow: rejectedRows.add,
      log,
    });
    inserts = await writer.commit();
  } catch (err) {
    await writer.rollback();
    await rejectedRows.finish().catch(() => {});
    throw describeProcessingError(err, { uploadId, file: file.uri }, log);
  }

  const rejectedRowsReport = await rejectedRows.finish().catch((err) => {
    log.error({ err }, 'could not write the rejected-rows report');
    return null;
  });

  const result = {
    rows: {
      total: counts.totalRows,
      valid: counts.validRows,
      rejected: counts.rejectedRows,
      inserted: inserts.inserted,
      duplicatesSkipped: inserts.duplicates,
    },
    shards: inserts.shards,
    rejectedRowsReport,
    sampleErrors: rejectedRows.sample,
  };
  log.info({ rows: result.rows, shards: result.shards }, 'processing finished');
  return result;
}

/** Turns any processing failure into an AppError the client can understand. */
function describeProcessingError(err, details, log) {
  // Our own errors (bad header, malformed CSV, empty file): pass them through.
  if (err instanceof AppError) {
    log.warn({ code: err.code, message: err.message }, 'processing rejected');
    err.details = { ...err.details, ...details };
    return err;
  }

  // A COMMIT failed after some shards had already committed.
  if (err.committedShards?.length > 0) {
    log.error({ err, committedShards: err.committedShards }, 'commit failed after some shards committed');
    return new AppError(
      500,
      'PARTIAL_COMMIT',
      'Some shards were saved before a failure. Uploading the same file again is safe.',
      { ...details, committedShards: err.committedShards },
    );
  }

  // Anything else (database down, GCS read error, ...): everything was rolled back.
  log.error({ err }, 'processing failed; all shard transactions rolled back');
  return new AppError(
    500,
    'PROCESSING_FAILED',
    'Processing failed and no rows were saved. The file is stored in GCS; upload it again to retry.',
    details,
  );
}
