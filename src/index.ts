#!/usr/bin/env node

import 'dotenv/config';
import { logger } from './utils/logger';
import { runETLPipeline } from './etl/pipeline';

/**
 * Main application entry point
 * Handles command line arguments and execution modes
 */
async function main() {
  const args = process.argv.slice(2);
  const command = args[0];

  try {
    switch (command) {
    case 'etl':
      logger.info('Running ETL pipeline...');
      await runETLPipeline();
      break;
    case 'api':
      logger.info('Starting API server...');
      await import('./api/server');
      break;
    default:
      console.log(`
NSW Geospatial ETL Pipeline

Usage:
  npm run etl    - Run the ETL pipeline
  npm run api    - Start the API server
  npm run dev    - Start in development mode
  npm test       - Run tests

Environment Variables:
  DB_HOST        - PostgreSQL host
  DB_PORT        - PostgreSQL port
  DB_NAME        - Database name
  DB_USER        - Database username
  DB_PASSWORD    - Database password
  ESRI_SERVICE_URL - ESRI Feature Service URL
  TARGET_CRS     - Target coordinate reference system
  LOG_LEVEL      - Logging level (debug, info, warn, error)
        `);
      process.exit(0);
    }
  } catch (error) {
    logger.error('Application failed:', error);
    process.exit(1);
  }
}

// Handle uncaught exceptions
process.on('uncaughtException', (error) => {
  logger.error('Uncaught Exception:', error);
  process.exit(1);
});

process.on('unhandledRejection', (reason, promise) => {
  logger.error('Unhandled Rejection at:', promise, 'reason:', reason);
  process.exit(1);
});

// Run main function
main();
