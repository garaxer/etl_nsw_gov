import { z } from 'zod';

/**
 * ESRI Feature Service response schemas
 */
export const ESRIGeometrySchema = z.object({
  x: z.number(),
  y: z.number(),
  spatialReference: z.object({
    wkid: z.number(),
    latestWkid: z.number().optional(),
  }),
});

export const ESRIFeatureSchema = z.object({
  attributes: z.record(z.unknown()),
  geometry: ESRIGeometrySchema,
});

export const ESRIFeatureSetSchema = z.object({
  features: z.array(ESRIFeatureSchema),
  exceededTransferLimit: z.boolean().optional(),
  spatialReference: z.object({
    wkid: z.number(),
    latestWkid: z.number().optional(),
  }),
});

/**
 * Transformed feature for database insertion
 */
export const TransformedFeatureSchema = z.object({
  geometry: z.string(), // WKT format
  attributes: z.record(z.unknown()),
  metadata: z.object({
    source_url: z.string(),
    ingestion_timestamp: z.date(),
    original_crs: z.string(),
    transformed_crs: z.string().optional(),
  }),
});

/**
 * Database configuration
 */
export const DatabaseConfigSchema = z.object({
  host: z.string(),
  port: z.number(),
  database: z.string(),
  username: z.string(),
  password: z.string(),
  ssl: z.boolean().optional(),
  pool: z.object({
    min: z.number(),
    max: z.number(),
  }).optional(),
});

/**
 * ETL pipeline configuration
 */
export const ETLConfigSchema = z.object({
  source: z.object({
    url: z.string().url(),
    batchSize: z.number(),
    maxRetries: z.number(),
    retryDelay: z.number(),
  }),
  transform: z.object({
    targetCRS: z.string(),
    sourceCRS: z.string().optional(),
  }),
  database: DatabaseConfigSchema,
});

// Type exports
export type ESRIGeometry = z.infer<typeof ESRIGeometrySchema>;
export type ESRIFeature = z.infer<typeof ESRIFeatureSchema>;
export type ESRIFeatureSet = z.infer<typeof ESRIFeatureSetSchema>;
export type TransformedFeature = z.infer<typeof TransformedFeatureSchema>;
export type DatabaseConfig = z.infer<typeof DatabaseConfigSchema>;
export type ETLConfig = z.infer<typeof ETLConfigSchema>;

/**
 * Pipeline status and metrics
 */
export interface PipelineStatus {
  status: 'idle' | 'running' | 'completed' | 'failed';
  startTime?: Date;
  endTime?: Date;
  featuresProcessed: number;
  featuresTotal?: number;
  currentBatch?: number;
  errors: {
    timestamp: Date;
    message: string;
    stack?: string;
  }[];
}

/**
 * Validation result
 */
export interface ValidationResult {
  sourceCount: number;
  destinationCount: number;
  isValid: boolean;
  discrepancies: string[];
}
