import 'dotenv/config';

function required(name) {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required environment variable: ${name}`);
  return value;
}

function int(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number.parseInt(raw, 10);
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`Environment variable ${name} must be a positive integer`);
  }
  return value;
}

const shardUrls = required('SHARD_DATABASE_URLS')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

const config = Object.freeze({
  port: int('PORT', 3000),
  logLevel: process.env.LOG_LEVEL || 'info',

  gcs: Object.freeze({
    // No key file: @google-cloud/storage resolves Application Default Credentials.
    bucket: required('GCS_BUCKET'),
    prefix: process.env.GCS_PREFIX || 'orders',
  }),

  upload: Object.freeze({
    maxFileBytes: int('MAX_UPLOAD_BYTES', 50 * 1024 * 1024),
  }),

  db: Object.freeze({
    shardUrls,
    logicalShards: int('LOGICAL_SHARDS', 64),
    poolSize: int('DB_POOL_SIZE', 10),
  }),

  ingest: Object.freeze({
    batchSize: int('INSERT_BATCH_SIZE', 1000),
    maxErrorsInResponse: int('MAX_ERRORS_IN_RESPONSE', 50),
  }),
});

if (config.db.logicalShards < config.db.shardUrls.length) {
  throw new Error('LOGICAL_SHARDS must be >= the number of physical shards');
}

export default config;
