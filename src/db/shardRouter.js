import { createHash } from 'node:crypto';

/**
 * Two-level, hash-based shard routing.
 *
 *   customer_id --md5--> logical shard (0..L-1) --range map--> physical shard (0..P-1)
 *
 * - Logical shards are fixed for the lifetime of the data (L is chosen large, e.g. 64).
 *   A row's logical shard never changes, and it is stored on the row.
 * - Physical shards are PostgreSQL databases. Each owns a contiguous range of logical shards.
 *   Adding a database = reassigning some logical shards to it and copying exactly those rows;
 *   no row ever needs to be re-hashed.
 *
 * md5 is used (not for security) because it is stable across languages and runs and is
 * available inside PostgreSQL too, so routing can be verified in SQL:
 *   SELECT ('x' || substr(md5(customer_id), 1, 8))::bit(32)::bigint % 64;
 */
export function logicalShardFor(customerId, logicalShards) {
  const digest = createHash('md5').update(customerId, 'utf8').digest();
  return digest.readUInt32BE(0) % logicalShards;
}

export function physicalShardFor(logicalShard, logicalShards, physicalShards) {
  return Math.floor((logicalShard * physicalShards) / logicalShards);
}

export function createShardRouter({ logicalShards, physicalShards }) {
  return {
    logicalShards,
    physicalShards,
    route(customerId) {
      const logical = logicalShardFor(customerId, logicalShards);
      return { logical, physical: physicalShardFor(logical, logicalShards, physicalShards) };
    },
  };
}
