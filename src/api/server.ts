import express from 'express';
import { ETLPipeline } from '../etl/pipeline';
import { logger } from '../utils/logger';
import { fetchJsonWithRetry } from '../utils/fetch';
import { ESRIUrlBuilder } from '../utils/url-builder';
import { PostgresClient } from '../clients/postgres';
import { appConfig } from '../config/index';

const app = express();
const port = process.env.PORT ?? 3000;

let currentPipeline: ETLPipeline | null = null;
let isRunning = false;
const dbClient = new PostgresClient(appConfig.database);

app.use(express.json());

const endpoints = {
  health: (req: express.Request, res: express.Response) => {
    res.json({
      status: 'healthy',
      timestamp: new Date().toISOString(),
      uptime: process.uptime(),
    });
  },

  pipelineStatus: (req: express.Request, res: express.Response) => {
    res.json(currentPipeline?.getStatus() ?? {
      status: 'idle',
      featuresProcessed: 0,
      errors: [],
    });
  },

  pipelineStart: async (req: express.Request, res: express.Response): Promise<void> => {
    if (isRunning) {
      res.status(409).json({
        error: 'Pipeline already running',
        status: currentPipeline?.getStatus(),
      });
      return;
    }

    try {
      isRunning = true;
      currentPipeline = new ETLPipeline();
      
      currentPipeline.execute()
        .then(() => { isRunning = false; })
        .catch(() => { isRunning = false; });

      res.json({
        message: 'Pipeline started',
        status: currentPipeline.getStatus(),
      });
    } catch (error) {
      isRunning = false;
      res.status(500).json({
        error: 'Failed to start pipeline',
        details: error instanceof Error ? error.message : 'Unknown error',
      });
    }
  },

  dataCount: async (req: express.Request, res: express.Response): Promise<void> => {
    try {
      const count = await dbClient.getCount();
      res.json({ count, timestamp: new Date().toISOString() });
    } catch (error) {
      res.status(500).json({
        error: 'Database query failed',
        details: error instanceof Error ? error.message : 'Unknown error',
      });
    }
  },

  connectivity: async (req: express.Request, res: express.Response): Promise<void> => {
    try {
      const urlBuilder = new ESRIUrlBuilder(appConfig.source.url);
      const data = await fetchJsonWithRetry(urlBuilder.buildServiceInfoUrl(), {}, 1, 1000, 10000);

      res.json({
        status: 'connected',
        serviceName: data.name ?? 'Unknown',
        geometryType: data.geometryType ?? 'Unknown',
        spatialReference: data.spatialReference ?? 'Unknown',
        timestamp: new Date().toISOString(),
      });
    } catch (error) {
      res.status(500).json({
        status: 'failed',
        error: error instanceof Error ? error.message : 'Unknown error',
        timestamp: new Date().toISOString(),
      });
    }
  },

  sampleQueries: async (req: express.Request, res: express.Response): Promise<void> => {
    try {
      const limit = Math.min(parseInt(req.query.limit as string) || 10, 100);
      const client = await dbClient.getClient();
      
      try {
        const result = await client.query(`
          SELECT 
            id,
            ST_AsGeoJSON(geometry) as geometry_geojson,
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
          features: result.rows.map(row => ({
            ...row,
            geometry_geojson: JSON.parse(row.geometry_geojson || '{}'),
          })),
          examples: {
            "Get features by category": "SELECT * FROM nsw_features_of_interest WHERE attributes->>'category' = 'Religious'",
            "Find features within bounding box": "SELECT attributes->>'generalname', ST_AsText(geometry) FROM nsw_features_of_interest WHERE ST_Within(geometry, ST_MakeEnvelope(150.5, -34.0, 151.5, -33.0, 4326))",
            "Features within 1km of Sydney Opera House": "SELECT attributes->>'generalname', ST_Distance(geometry, ST_Point(151.2153, -33.8568)::geography) as distance_m FROM nsw_features_of_interest WHERE ST_DWithin(geometry, ST_Point(151.2153, -33.8568)::geography, 1000) ORDER BY distance_m",
            "Count by category": "SELECT attributes->>'category' as category, COUNT(*) FROM nsw_features_of_interest GROUP BY attributes->>'category' ORDER BY COUNT(*) DESC",
            "GeoJSON export": "SELECT jsonb_build_object('type', 'FeatureCollection', 'features', jsonb_agg(jsonb_build_object('type', 'Feature', 'geometry', ST_AsGeoJSON(geometry)::jsonb, 'properties', attributes))) FROM nsw_features_of_interest LIMIT 100"
          },
          count: result.rows.length,
          timestamp: new Date().toISOString(),
        });
      } finally {
        client.release();
      }
    } catch (error) {
      res.status(500).json({
        error: 'Database query failed',
        details: error instanceof Error ? error.message : 'Unknown error',
      });
    }
  },
};

// Routes
app.get('/health', endpoints.health);
app.get('/api/pipeline/status', endpoints.pipelineStatus);
app.post('/api/pipeline/start', endpoints.pipelineStart);
app.get('/api/data/count', endpoints.dataCount);
app.get('/api/test/connectivity', endpoints.connectivity);
app.get('/api/sample/queries', endpoints.sampleQueries);

// Error handling
app.use((error: Error, req: express.Request, res: express.Response, next: express.NextFunction) => {
  logger.error('Express error:', error);
  res.status(500).json({
    error: 'Internal server error',
    timestamp: new Date().toISOString(),
  });
});

// Only start server if not in test environment
if (process.env.NODE_ENV !== 'test') {
  app.listen(port, () => {
    logger.info(`ETL API server running on port ${port}`);
  });
}

export default app;
