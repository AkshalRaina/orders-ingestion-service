/**
 * Applies db/schema.sql to every physical shard in SHARD_DATABASE_URLS.
 * The schema is idempotent (IF NOT EXISTS), so this is safe to re-run.
 */
import { readFile } from 'node:fs/promises';
import pg from 'pg';
import config from '../src/config/index.js';

const schema = await readFile(new URL('../db/schema.sql', import.meta.url), 'utf8');

let failed = false;
for (const [index, connectionString] of config.db.shardUrls.entries()) {
  const client = new pg.Client({ connectionString });
  try {
    await client.connect();
    await client.query('BEGIN');
    await client.query(schema);
    await client.query('COMMIT');
    console.log(`shard ${index}: schema applied`);
  } catch (err) {
    failed = true;
    await client.query('ROLLBACK').catch(() => {});
    console.error(`shard ${index}: migration failed: ${err.message}`);
  } finally {
    await client.end().catch(() => {});
  }
}

process.exit(failed ? 1 : 0);
