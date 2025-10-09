import 'dotenv/config';
import type { ETLConfig } from '../types/index';
import { CRS, BATCH, RETRY } from '../constants/index';

/**
 * Application configuration with environment variable overrides
 */
export const appConfig: ETLConfig = {
  source: {
    url: process.env.ESRI_SERVICE_URL ?? 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3',
    batchSize: parseInt(process.env.BATCH_SIZE ?? BATCH.DEFAULT_SIZE.toString(), 10),
    maxRetries: parseInt(process.env.MAX_RETRIES ?? RETRY.MAX_ATTEMPTS.toString(), 10),
    retryDelay: parseInt(process.env.RETRY_DELAY ?? RETRY.DEFAULT_DELAY.toString(), 10),
  },
  transform: {
    targetCRS: process.env.TARGET_CRS ?? CRS.GDA2020,
    requestedCRS: process.env.REQUESTED_CRS ?? CRS.GDA2020, // What we request from nsw
  },
  database: {
    host: process.env.DB_HOST ?? 'localhost',
    port: parseInt(process.env.DB_PORT ?? '5432', 10),
    database: process.env.DB_NAME ?? 'geospatial_etl',
    username: process.env.DB_USER ?? 'postgres',
    password: process.env.DB_PASSWORD ?? 'password',
    ssl: process.env.DB_SSL === 'true',
    pool: {
      min: 2,
      max: 10,
    },
  },
};
