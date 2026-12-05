import { parse } from 'csv-parse';
import { AppError } from '../lib/errors.js';
import { findMissingColumns, normalizeHeader, validateOrder } from '../validation/order.js';

const LOG_PROGRESS_EVERY = 2000;

/**
 * Reads a CSV stream row by row: parse → validate → hand valid rows to the shard writer.
 *
 * Memory stays small whatever the file size: `for await` reads one row at a time, and while
 * we wait for a database batch insert, reading pauses until we ask for the next row.
 *
 * @param {object} options
 * @param {import('node:stream').Readable} options.source   the CSV bytes (here: a GCS read stream)
 * @param {import('../db/shardedOrderWriter.js').ShardedOrderWriter} options.writer
 * @param {(rejected: { line: number, errors: string[], row: object }) => Promise<void>} options.onRejectedRow
 * @param {import('pino').Logger} options.log
 * @returns {Promise<{ totalRows: number, validRows: number, rejectedRows: number }>}
 */
export async function ingestCsv({ source, writer, onRejectedRow, log }) {
  let headers = [];
  const parser = parse({
    columns: (rawHeaders) => (headers = normalizeHeader(rawHeaders)), // first line = column names
    bom: true,
    trim: true,
    skip_empty_lines: true,
    relax_column_count: true, // a row with too few/many columns becomes a rejected row, not a crash
    info: true, // gives the line number of each row
  });

  // .pipe() does not pass errors along, so forward source errors to the parser ourselves.
  source.on('error', (err) => parser.destroy(err));
  const rows = source.pipe(parser);

  const counts = { totalRows: 0, validRows: 0, rejectedRows: 0 };

  try {
    for await (const { record: row, info } of rows) {
      if (counts.totalRows === 0) {
        checkHeader(headers);
      }
      counts.totalRows += 1;

      const result = validateOrder(row);
      if (result.ok) {
        counts.validRows += 1;
        await writer.add(result.order);
      } else {
        counts.rejectedRows += 1;
        await onRejectedRow({ line: info.lines, errors: result.errors, row });
      }

      if (counts.totalRows % LOG_PROGRESS_EVERY === 0) {
        log.info(counts, 'processing progress');
      }
    }
  } catch (err) {
    throw isCsvSyntaxError(err) ? new AppError(422, 'CSV_PARSE_ERROR', `Malformed CSV: ${err.message}`) : err;
  } finally {
    source.destroy(); // stop downloading if we stopped early
  }

  if (counts.totalRows === 0) {
    throw new AppError(422, 'EMPTY_FILE', 'CSV contains no data rows');
  }
  return counts;
}

function checkHeader(headers) {
  const missing = findMissingColumns(headers);
  if (missing.length > 0) {
    throw new AppError(422, 'INVALID_HEADER', `CSV is missing required columns: ${missing.join(', ')}`);
  }
}

function isCsvSyntaxError(err) {
  return typeof err.code === 'string' && err.code.startsWith('CSV_');
}
