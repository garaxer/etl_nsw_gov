import request from 'supertest';
import app from '../../src/api/server.js';

// Mock the config and database to avoid real connections during tests
jest.mock('../../src/config/index.js', () => ({
  appConfig: {
    source: {
      url: 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3',
      batchSize: 10,
      maxRetries: 1,
      retryDelay: 100,
    },
    transform: {
      sourceCRS: 'EPSG:4326',
      targetCRS: 'EPSG:7844',
    },
    database: {
      host: 'localhost',
      port: 5432,
      database: 'test_db',
      username: 'test',
      password: 'test',
      ssl: false,
      pool: { min: 1, max: 2 },
    },
  },
}));

jest.mock('pg', () => ({
  Pool: jest.fn().mockImplementation(() => ({
    connect: jest.fn().mockResolvedValue({
      query: jest.fn().mockResolvedValue({ rows: [{ count: '100' }] }),
      release: jest.fn(),
    }),
  })),
}));

describe('API Server Integration Tests', () => {
  describe('Health Check', () => {
    it('should return health status', async () => {
      const response = await request(app)
        .get('/health')
        .expect(200);

      expect(response.body).toHaveProperty('status', 'healthy');
      expect(response.body).toHaveProperty('timestamp');
      expect(response.body).toHaveProperty('uptime');
    });
  });

  describe('Pipeline Status', () => {
    it('should return idle status when no pipeline is running', async () => {
      const response = await request(app)
        .get('/api/pipeline/status')
        .expect(200);

      expect(response.body).toHaveProperty('status', 'idle');
      expect(response.body).toHaveProperty('featuresProcessed', 0);
      expect(response.body).toHaveProperty('errors');
    });
  });

  describe('Data Count', () => {
    it('should return feature count from database', async () => {
      const response = await request(app)
        .get('/api/data/count')
        .expect(200);

      expect(response.body).toHaveProperty('count');
      expect(response.body).toHaveProperty('timestamp');
      expect(typeof response.body.count).toBe('number');
    });
  });

  describe('Connectivity Test', () => {
    it('should test ESRI service connectivity', async () => {
      const response = await request(app)
        .get('/api/test/connectivity')
        .expect(200);

      expect(response.body).toHaveProperty('status');
      expect(response.body).toHaveProperty('timestamp');
    });
  });
});
