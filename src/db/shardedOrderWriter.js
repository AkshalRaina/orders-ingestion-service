/**
 * Writes orders to the correct shard, in batches, inside transactions.
 *
 * How it works:
 *   - add(order)  → finds the order's shard and puts the order in that shard's buffer.
 *                   When a buffer reaches `batchSize` rows, it is written with ONE insert.
 *   - commit()    → writes the leftover rows and commits every shard.
 *   - rollback()  → undoes everything on every shard (used when anything fails).
 *
 * Each shard gets one transaction per upload, started on its first insert.
 *
 * Note: separate databases cannot commit as one unit. If a COMMIT fails after other shards
 * have committed, the error lists them in `err.committedShards`. Because inserts use
 * ON CONFLICT DO NOTHING, uploading the same file again safely fills in the missing rows.
 */

// Inserts a whole batch in one statement. Each $n is an array holding one column for every row,
// and unnest() turns the arrays back into rows. Rows whose order_id already exists are skipped.
const INSERT_BATCH_SQL = `
  INSERT INTO orders (order_id, customer_id, order_date, order_amount, status, logical_shard, upload_id)
  SELECT order_id, customer_id, order_date, order_amount, status, logical_shard, $7::uuid
  FROM unnest($1::uuid[], $2::text[], $3::timestamptz[], $4::numeric[], $5::text[], $6::smallint[])
       AS batch(order_id, customer_id, order_date, order_amount, status, logical_shard)
  ON CONFLICT (order_id) DO NOTHING`;

export class ShardedOrderWriter {
  /**
   * @param {object} options
   * @param {import('pg').Pool[]} options.pools  one connection pool per shard
   * @param {{ route(customerId: string): { logical: number, physical: number } }} options.router
   * @param {string} options.uploadId
   * @param {number} options.batchSize
   * @param {import('pino').Logger} options.log
   */
  constructor({ pools, router, uploadId, batchSize, log }) {
    this.router = router;
    this.uploadId = uploadId;
    this.batchSize = batchSize;
    this.log = log;

    // Everything we track for one shard lives in one object.
    this.shards = pools.map((pool, index) => ({
      index,
      pool,
      bufferedRows: [],
      connection: null, // a pg client with an open transaction, once this shard gets its first insert
      stats: { received: 0, inserted: 0, duplicates: 0, batches: 0 },
    }));
  }

  async add(order) {
    const { logical, physical } = this.router.route(order.customerId);
    const shard = this.shards[physical];

    shard.bufferedRows.push({ ...order, logicalShard: logical });
    shard.stats.received += 1;

    if (shard.bufferedRows.length >= this.batchSize) {
      await this.writeBatch(shard);
    }
  }

  async commit() {
    for (const shard of this.shards) {
      await this.writeBatch(shard);
    }

    const committedShards = [];
    for (const shard of this.shards) {
      if (!shard.connection) continue;
      try {
        await shard.connection.query('COMMIT');
      } catch (err) {
        err.committedShards = committedShards;
        throw err;
      }
      shard.connection.release();
      shard.connection = null;
      committedShards.push(shard.index);
    }

    return this.summary();
  }

  async rollback() {
    for (const shard of this.shards) {
      if (!shard.connection) continue;
      try {
        await shard.connection.query('ROLLBACK');
        shard.connection.release();
      } catch (err) {
        this.log.error({ err, shard: shard.index }, 'rollback failed; closing the connection');
        shard.connection.release(err); // passing an error closes it instead of reusing it
      }
      shard.connection = null;
    }
  }

  summary() {
    const shards = this.shards
      .filter((shard) => shard.stats.received > 0)
      .map((shard) => ({ shard: shard.index, ...shard.stats }));

    let inserted = 0;
    let duplicates = 0;
    for (const shard of shards) {
      inserted += shard.inserted;
      duplicates += shard.duplicates;
    }
    return { inserted, duplicates, shards };
  }

  // --- internal -------------------------------------------------------------------------------

  async writeBatch(shard) {
    const rows = shard.bufferedRows;
    if (rows.length === 0) return;
    shard.bufferedRows = [];

    const connection = await this.openTransaction(shard);
    const result = await connection.query(INSERT_BATCH_SQL, [
      rows.map((row) => row.orderId),
      rows.map((row) => row.customerId),
      rows.map((row) => row.orderDate),
      rows.map((row) => row.orderAmount),
      rows.map((row) => row.status),
      rows.map((row) => row.logicalShard),
      this.uploadId,
    ]);

    shard.stats.batches += 1;
    shard.stats.inserted += result.rowCount;
    shard.stats.duplicates += rows.length - result.rowCount;
    this.log.debug({ shard: shard.index, rows: rows.length, inserted: result.rowCount }, 'batch written');
  }

  async openTransaction(shard) {
    if (shard.connection) return shard.connection;

    const connection = await shard.pool.connect();
    try {
      await connection.query('BEGIN');
    } catch (err) {
      connection.release(err);
      throw err;
    }
    shard.connection = connection;
    return connection;
  }
}
