import pg from 'pg';
import config from '../config/index.js';
import logger from '../lib/logger.js';

// Return NUMERIC as string so amounts never pass through a float.
pg.types.setTypeParser(pg.types.builtins.NUMERIC, (v) => v);

/** One connection pool per physical shard, indexed by physical shard number. */
export const pools = config.db.shardUrls.map((connectionString, index) => {
  const pool = new pg.Pool({
    connectionString,
    max: config.db.poolSize,
    application_name: `orders-ingestion-shard-${index}`,
  });
  pool.on('error', (err) => logger.error({ err, shard: index }, 'idle client error on shard pool'));
  return pool;
});

export async function closePools() {
  await Promise.all(pools.map((p) => p.end()));
}
