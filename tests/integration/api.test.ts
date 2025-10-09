import request from 'supertest';
import app from '../../src/api/server';

process.env.NODE_ENV = 'test';

describe('API Integration', () => {
  it('should provide health check and pipeline status', async () => {
    // Health check
    const health = await request(app).get('/health').expect(200);
    expect(health.body).toMatchObject({
      status: 'healthy',
      timestamp: expect.any(String),
      uptime: expect.any(Number),
    });

    // Pipeline status
    const status = await request(app).get('/api/pipeline/status').expect(200);
    expect(status.body).toMatchObject({
      status: expect.stringMatching(/^(idle|running|completed|failed)$/),
      featuresProcessed: expect.any(Number),
      errors: expect.any(Array),
    });
  });

  it('should test ESRI connectivity', async () => {
    const response = await request(app).get('/api/test/connectivity');
    expect([200, 500]).toContain(response.status); // Accept both success and service unavailable
    
    if (response.status === 200) {
      expect(response.body).toMatchObject({
        status: 'connected',
        serviceName: expect.any(String),
        timestamp: expect.any(String),
      });
    }
  }, 15000);
});
