import { once } from 'node:events';
import * as storage from './storage.js';

/**
 * Collects the rows that failed validation. Each rejected row is:
 *   1. logged (with its line number and reasons)
 *   2. written to a separate GCS file, `<upload>.rejects.ndjson`, one JSON object per line
 *   3. kept in `sample` (only the first few) so the API response can show them
 *
 * The GCS file is only created if at least one row is rejected.
 */
export class RejectedRowsReport {
  constructor({ objectName, sampleSize, log }) {
    this.objectName = objectName;
    this.sampleSize = sampleSize;
    this.log = log;
    this.sample = [];
    this.stream = null;
  }

  // Arrow function so it can be passed around as a callback.
  add = async ({ line, errors, row }) => {
    this.log.warn({ line, errors }, 'rejected record');

    if (this.sample.length < this.sampleSize) {
      this.sample.push({ line, errors });
    }

    if (!this.stream) {
      this.stream = storage.openWriteStream(this.objectName, 'application/x-ndjson');
    }
    const hasRoom = this.stream.write(`${JSON.stringify({ line, errors, row })}\n`);
    if (!hasRoom) {
      await once(this.stream, 'drain'); // wait for GCS to catch up
    }
  };

  /** Finishes the GCS file. Returns its gs:// URI, or null if no row was rejected. */
  async finish() {
    if (!this.stream) return null;
    this.stream.end();
    await once(this.stream, 'finish');
    return storage.gcsUri(this.objectName);
  }
}
