import busboy from 'busboy';
import { AppError } from './errors.js';

/**
 * Reads one uploaded file from a multipart/form-data request and passes it to `handleFile`
 * as a stream. The file is never saved to disk or loaded fully into memory.
 *
 * Resolves with whatever `handleFile` returns.
 *
 * @param {import('express').Request} req
 * @param {{ fieldName: string, maxFileBytes: number }} options
 * @param {(file: import('node:stream').Readable, info: { filename: string, mimeType: string }) => Promise<any>} handleFile
 */
export function receiveFile(req, { fieldName, maxFileBytes }, handleFile) {
  return new Promise((resolve, reject) => {
    if (!req.is('multipart/form-data')) {
      reject(new AppError(400, 'INVALID_CONTENT_TYPE', 'Expected multipart/form-data'));
      return;
    }

    const form = busboy({ headers: req.headers, limits: { files: 1, fileSize: maxFileBytes } });
    let fileHandled = null; // the promise returned by handleFile

    // On failure: stop parsing, throw away the rest of the request body, and reject.
    // (Calling reject twice is harmless: a promise only settles once.)
    const fail = (err) => {
      req.unpipe(form);
      req.resume();
      reject(err);
    };

    form.on('file', (name, file, info) => {
      if (name !== fieldName || fileHandled) {
        file.resume(); // not the field we want: skip it
        return;
      }
      file.on('limit', () => {
        file.destroy(new AppError(413, 'FILE_TOO_LARGE', `File exceeds ${maxFileBytes} bytes`));
      });
      fileHandled = handleFile(file, { filename: info.filename, mimeType: info.mimeType });
      fileHandled.catch(fail); // fail right away, don't wait for the rest of the body
    });

    form.on('close', () => {
      if (!fileHandled) {
        fail(new AppError(400, 'FILE_REQUIRED', `Attach the orders CSV in the "${fieldName}" form field`));
        return;
      }
      fileHandled.then(resolve, fail);
    });

    form.on('error', () => fail(new AppError(400, 'MALFORMED_MULTIPART', 'Malformed multipart body')));

    req.on('close', () => {
      if (!req.complete) fail(new AppError(400, 'REQUEST_ABORTED', 'Client aborted the upload'));
    });

    req.pipe(form);
  });
}
