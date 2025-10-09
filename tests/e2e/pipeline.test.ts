import { ETLPipeline } from '../../src/etl/pipeline';
import { PostgresClient } from '../../src/clients/postgres/client';
import { appConfig } from '../../src/config/index';

jest.mock('../../src/config/index', () => ({
  appConfig: {
    transform: { targetCRS: 'EPSG:7844', requestedCRS: 'EPSG:7844' },
    source: {
      url: 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3',
    },
    database: {
      host: 'localhost',
      port: 5432,
      database: 'test_geospatial_etl',
      username: 'postgres',
      password: 'password',
      ssl: false,
    },
  },
}));

describe('E2E: Full Pipeline Test', () => {
  let dbClient: PostgresClient;

  beforeAll(async () => {
    // Initialize database client
    dbClient = new PostgresClient(appConfig.database);
    
    // Setup test schema
    await dbClient.initSchema();
  }, 30000);

  afterAll(async () => {
    await dbClient?.close();
  });

  it('should extract, transform, and load features into database', async () => {
    // Run pipeline with only 2 batches for testing
    const pipeline = new ETLPipeline(2);
    
    await pipeline.execute();
    
    // Verify features were loaded into database
    const count = await dbClient.getCount();
    expect(count).toBeGreaterThan(0);
    expect(count).toBeLessThanOrEqual(2000); // Max 2 batches * 1000 batch size
    
    // Verify pipeline completed successfully
    const status = pipeline.getStatus();
    expect(status.status).toBe('completed');
    expect(status.featuresProcessed).toBe(count);
    expect(status.errors).toHaveLength(0);
    
    console.log(`Pipeline test completed: ${count} features loaded`);
  }, 60000); // 60 second timeout for network requests and database operations
});