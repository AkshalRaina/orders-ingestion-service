import { Storage } from '@google-cloud/storage';
import { pipeline } from 'node:stream/promises';
import config from '../config/index.js';

/**
 * No credentials are passed. The client library resolves Application Default Credentials:
 *  - locally:  `gcloud auth application-default login` (~/.config/gcloud/application_default_credentials.json)
 *  - on GCP:   the attached service account via the metadata server (Cloud Run, GKE Workload Identity, GCE)
 */
const storage = new Storage();
const bucket = storage.bucket(config.gcs.bucket);

export function objectNameFor(uploadId, originalName, now = new Date()) {
  const safeName = (originalName || 'orders.csv').replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 100);
  const day = now.toISOString().slice(0, 10).replaceAll('-', '/');
  return `${config.gcs.prefix}/${day}/${uploadId}/${safeName}`;
}

export function gcsUri(objectName) {
  return `gs://${config.gcs.bucket}/${objectName}`;
}

/**
 * Streams `source` into a new GCS object. Memory use is bounded by stream buffers,
 * not by file size. `ifGenerationMatch: 0` makes the write fail rather than overwrite.
 */
export async function uploadStream(source, objectName, { contentType, metadata }) {
  const file = bucket.file(objectName);
  await pipeline(
    source,
    file.createWriteStream({
      resumable: false, // single request; resumable sessions only pay off for much larger files
      contentType,
      metadata: { metadata },
      preconditionOpts: { ifGenerationMatch: 0 },
      validation: 'crc32c',
    }),
  );
  const [meta] = await file.getMetadata();
  return { objectName, uri: gcsUri(objectName), size: Number(meta.size), generation: meta.generation };
}

/** Reads a specific generation of an object back as a stream. */
export function readStream(objectName, generation) {
  return bucket.file(objectName, { generation }).createReadStream({ validation: 'crc32c' });
}

/** Opens a write stream to a new object (used for the rejected-rows report). */
export function openWriteStream(objectName, contentType) {
  return bucket.file(objectName).createWriteStream({ contentType, resumable: false });
}
