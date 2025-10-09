import 'dotenv/config';
import type { ETLConfig } from '../types/index';
import { CRS } from '../constants/index';

/**
 * Application configuration with environment variable overrides
 */
export const appConfig: ETLConfig = {
  source: {
    url: process.env.ESRI_SERVICE_URL ?? 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3',
    batchSize: parseInt(process.env.EXTRACT_BATCH_SIZE ?? '1000', 10),
    maxRetries: parseInt(process.env.MAX_RETRIES ?? '3', 10),
    retryDelay: parseInt(process.env.RETRY_DELAY ?? '1000', 10),
  },
  loader: {
    batchSize: parseInt(process.env.LOAD_BATCH_SIZE ?? '500', 10),
  },
  transform: {
    targetCRS: process.env.TARGET_CRS ?? CRS.GDA2020,
    requestedCRS: process.env.REQUESTED_CRS ?? CRS.GDA2020, // What we request from nsw
  },
  database: {
    host: process.env.DB_HOST ?? 'localhost',
    port: parseInt(process.env.DB_PORT ?? '5432', 10),
    database: process.env.DB_NAME ?? 'geospatial_etl',
    user: process.env.DB_USER ?? 'postgres',
    password: process.env.DB_PASSWORD ?? 'password',
    ssl: process.env.DB_SSL === 'true',
    pool: {
      min: 2,
      max: 10,
    },
  },
};
