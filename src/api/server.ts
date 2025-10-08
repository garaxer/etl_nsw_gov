import express from 'express';
import { ETLPipeline } from '../etl/pipeline.js';
import { logger } from '../utils/logger.js';
import { Pool } from 'pg';
import { appConfig } from '../config/index.js';

const app = express();
const port = process.env.PORT || 3000;

// Global pipeline instance
let currentPipeline: ETLPipeline | null = null;
let isRunning = false;

// Database pool for API queries
const dbPool = new Pool(appConfig.database);

app.use(express.json());

/**
 * Health check endpoint
 */
app.get('/health', (req, res) => {
  res.json({
    status: 'healthy',
    timestamp: new Date().toISOString(),
    uptime: process.uptime(),
  });
});

/**
 * Get pipeline status
 */
app.get('/api/pipeline/status', (req, res) => {
  if (currentPipeline) {
    res.json(currentPipeline.getStatus());
  } else {
    res.json({
      status: 'idle',
      featuresProcessed: 0,
      errors: [],
    });
  }
});

/**
 * Start ETL pipeline
 */
app.post('/api/pipeline/start', async (req, res): Promise<void> => {
  if (isRunning) {
    res.status(409).json({
      error: 'Pipeline is already running',
      status: currentPipeline?.getStatus(),
    });
    return;
  }

  try {
    isRunning = true;
    currentPipeline = new ETLPipeline();

    // Run pipeline asynchronously
    currentPipeline.execute()
      .then(() => {
        logger.info('Pipeline completed via API');
        isRunning = false;
      })
      .catch((error) => {
        logger.error('Pipeline failed via API:', error);
        isRunning = false;
      });

    res.json({
      message: 'Pipeline started successfully',
      status: currentPipeline.getStatus(),
    });
  } catch (error) {
    isRunning = false;
    logger.error('Failed to start pipeline:', error);
    res.status(500).json({
      error: 'Failed to start pipeline',
      details: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

/**
 * Get feature count from database
 */
app.get('/api/data/count', async (req, res) => {
  try {
    const client = await dbPool.connect();
    try {
      const result = await client.query('SELECT COUNT(*) as count FROM nsw_features_of_interest');
      res.json({
        count: parseInt(result.rows[0]?.count || '0', 10),
        timestamp: new Date().toISOString(),
      });
    } finally {
      client.release();
    }
  } catch (error) {
    logger.error('Database count query failed:', error);
    res.status(500).json({
      error: 'Database query failed',
      details: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

/**
 * Get sample data from database
 */
app.get('/api/data/sample', async (req, res) => {
  try {
    const limit = Math.min(parseInt(req.query.limit as string) || 10, 100);
    const client = await dbPool.connect();

    try {
      const result = await client.query(`
        SELECT 
          id,
          ST_AsText(geometry) as geometry_wkt,
          ST_X(geometry) as longitude,
          ST_Y(geometry) as latitude,
          attributes,
          source_url,
          ingestion_timestamp,
          original_crs,
          transformed_crs
        FROM nsw_features_of_interest 
        ORDER BY id 
        LIMIT $1
      `, [limit]);

      res.json({
        features: result.rows,
        count: result.rows.length,
        timestamp: new Date().toISOString(),
      });
    } finally {
      client.release();
    }
  } catch (error) {
    logger.error('Database sample query failed:', error);
    res.status(500).json({
      error: 'Database query failed',
      details: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

/**
 * Get geospatial bounds of loaded data
 */
app.get('/api/data/bounds', async (req, res) => {
  try {
    const client = await dbPool.connect();
    try {
      const result = await client.query(`
        SELECT 
          ST_XMin(ST_Extent(geometry)) as min_lon,
          ST_YMin(ST_Extent(geometry)) as min_lat,
          ST_XMax(ST_Extent(geometry)) as max_lon,
          ST_YMax(ST_Extent(geometry)) as max_lat,
          COUNT(*) as feature_count
        FROM nsw_features_of_interest
      `);

      const row = result.rows[0];
      res.json({
        bounds: {
          minLon: parseFloat(row?.min_lon || '0'),
          minLat: parseFloat(row?.min_lat || '0'),
          maxLon: parseFloat(row?.max_lon || '0'),
          maxLat: parseFloat(row?.max_lat || '0'),
        },
        featureCount: parseInt(row?.feature_count || '0', 10),
        timestamp: new Date().toISOString(),
      });
    } finally {
      client.release();
    }
  } catch (error) {
    logger.error('Database bounds query failed:', error);
    res.status(500).json({
      error: 'Database query failed',
      details: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

/**
 * Test ESRI service connectivity
 */
app.get('/api/test/connectivity', async (req, res) => {
  try {
    const response = await fetch(`${appConfig.source.url}?f=json`, {
      signal: AbortSignal.timeout(10000),
      headers: {
        'User-Agent': 'NSW-Geospatial-ETL/1.0.0',
      },
    });

    if (!response.ok) {
      throw new Error(`HTTP ${response.status}: ${response.statusText}`);
    }

    const data = await response.json() as any;

    res.json({
      status: 'connected',
      serviceName: data.name || 'Unknown',
      geometryType: data.geometryType || 'Unknown',
      spatialReference: data.spatialReference || 'Unknown',
      timestamp: new Date().toISOString(),
    });
  } catch (error) {
    logger.error('ESRI service connectivity test failed:', error);
    res.status(500).json({
      status: 'failed',
      error: error instanceof Error ? error.message : 'Unknown error',
      timestamp: new Date().toISOString(),
    });
  }
});

/**
 * Error handling middleware
 */
app.use((error: Error, req: express.Request, res: express.Response, next: express.NextFunction) => {
  logger.error('Express error:', error);
  res.status(500).json({
    error: 'Internal server error',
    timestamp: new Date().toISOString(),
  });
});

/**
 * Start the server
 */
app.listen(port, () => {
  logger.info(`ETL API server running on port ${port}`);
  logger.info(`Health check: http://localhost:${port}/health`);
  logger.info(`Pipeline status: http://localhost:${port}/api/pipeline/status`);
});

export default app;
