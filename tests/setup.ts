import { logger } from '../src/utils/logger.js';

// Mock logger during tests to reduce noise
logger.transports.forEach(transport => {
  transport.silent = true;
});

// Set test environment variables
process.env.NODE_ENV = 'test';
process.env.LOG_LEVEL = 'error';

// Global test timeout
jest.setTimeout(30000);
