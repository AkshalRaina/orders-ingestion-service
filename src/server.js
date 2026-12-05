import config from './config/index.js';
import logger from './lib/logger.js';
import { closePools } from './db/pools.js';
import { createApp } from './app.js';

const server = createApp().listen(config.port, () => {
  logger.info(
    { port: config.port, physicalShards: config.db.shardUrls.length, logicalShards: config.db.logicalShards },
    'server listening',
  );
});

// Uploads can take a few seconds end to end; don't cut them off at the default request timeout.
server.requestTimeout = 5 * 60 * 1000;

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info({ signal }, 'shutting down: finishing in-flight requests');
  server.close(async () => {
    await closePools();
    logger.info('shutdown complete');
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 30_000).unref();
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
