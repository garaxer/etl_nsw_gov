import config from 'config';
import { ETLConfigSchema, type ETLConfig } from '../types/index.js';
import { logger } from '../utils/logger.js';

/**
 * Load and validate application configuration
 */
function loadConfig(): ETLConfig {
  const rawConfig = {
    source: {
      url: process.env.ESRI_SERVICE_URL || config.get('source.url'),
      batchSize: parseInt(process.env.BATCH_SIZE || config.get('source.batchSize'), 10),
      maxRetries: parseInt(process.env.MAX_RETRIES || config.get('source.maxRetries'), 10),
      retryDelay: parseInt(process.env.RETRY_DELAY || config.get('source.retryDelay'), 10),
    },
    transform: {
      targetCRS: process.env.TARGET_CRS || config.get('transform.targetCRS'),
      sourceCRS: process.env.SOURCE_CRS || config.get('transform.sourceCRS'),
    },
    database: {
      host: process.env.DB_HOST || config.get('database.host'),
      port: parseInt(process.env.DB_PORT || config.get('database.port'), 10),
      database: process.env.DB_NAME || config.get('database.database'),
      username: process.env.DB_USER || config.get('database.username'),
      password: process.env.DB_PASSWORD || config.get('database.password'),
      ssl: process.env.DB_SSL === 'true' || config.get('database.ssl'),
      pool: config.get('database.pool'),
    },
  };

  try {
    const validatedConfig = ETLConfigSchema.parse(rawConfig);
    logger.info('Configuration loaded and validated successfully');
    return validatedConfig;
  } catch (error) {
    logger.error('Configuration validation failed:', error);
    throw new Error('Invalid configuration');
  }
}

export const appConfig = loadConfig();
