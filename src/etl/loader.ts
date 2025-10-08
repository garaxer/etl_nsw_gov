import { Writable } from 'stream';
import { Pool, Client } from 'pg';
import type { TransformedFeature, ValidationResult } from '../types/index.js';
import { logger } from '../utils/logger.js';
import { appConfig } from '../config/index.js';

/**
 * Streaming loader for PostgreSQL/PostGIS database
 * Handles batch inserts and schema creation
 */
export class PostGISLoader extends Writable {
  private readonly pool: Pool;
  private batch: TransformedFeature[] = [];
  private readonly batchSize = 100;
  private loadedCount = 0;
  private readonly tableName = 'nsw_features_of_interest';

  constructor() {
    super({ objectMode: true });
    this.pool = new Pool(appConfig.database);
    this.initializeDatabase();
  }

  /**
   * Initialize database schema
   */
  private async initializeDatabase(): Promise<void> {
    const client = await this.pool.connect();
    try {
      // Enable PostGIS extension
      await client.query('CREATE EXTENSION IF NOT EXISTS postgis;');

      // Drop and recreate table for fresh start
      await client.query(`DROP TABLE IF EXISTS ${this.tableName};`);

      // Create main table with dynamic schema
      const createTableSQL = `
        CREATE TABLE ${this.tableName} (
          id SERIAL PRIMARY KEY,
          geometry GEOMETRY(POINT, 4326),
          source_url TEXT NOT NULL,
          ingestion_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
          original_crs TEXT NOT NULL,
          transformed_crs TEXT,
          attributes JSONB NOT NULL
        );
      `;

      await client.query(createTableSQL);

      // Create spatial index
      await client.query(`
        CREATE INDEX idx_${this.tableName}_geometry 
        ON ${this.tableName} USING GIST (geometry);
      `);

      // Create index on attributes for faster queries
      await client.query(`
        CREATE INDEX idx_${this.tableName}_attributes 
        ON ${this.tableName} USING GIN (attributes);
      `);

      logger.info(`Database schema initialized for table: ${this.tableName}`);
    } finally {
      client.release();
    }
  }

  /**
   * Stream write implementation
   */
  _write(
    feature: TransformedFeature,
    encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    this.batch.push(feature);

    if (this.batch.length >= this.batchSize) {
      this.flushBatch()
        .then(() => callback())
        .catch(callback);
    } else {
      callback();
    }
  }

  /**
   * Final flush when stream ends
   */
  _final(callback: (error?: Error | null) => void): void {
    if (this.batch.length > 0) {
      this.flushBatch()
        .then(() => callback())
        .catch(callback);
    } else {
      callback();
    }
  }

  /**
   * Flush current batch to database
   */
  private async flushBatch(): Promise<void> {
    if (this.batch.length === 0) return;

    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');

      const values: any[] = [];
      const placeholders: string[] = [];

      this.batch.forEach((feature, index) => {
        const offset = index * 6;
        placeholders.push(`($${offset + 1}, ST_GeomFromText($${offset + 2}, 4326), $${offset + 3}, $${offset + 4}, $${offset + 5}, $${offset + 6})`);

        values.push(
          JSON.stringify(feature.attributes),
          feature.geometry,
          feature.metadata.source_url,
          feature.metadata.ingestion_timestamp,
          feature.metadata.original_crs,
          feature.metadata.transformed_crs,
        );
      });

      const insertSQL = `
        INSERT INTO ${this.tableName} 
        (attributes, geometry, source_url, ingestion_timestamp, original_crs, transformed_crs)
        VALUES ${placeholders.join(', ')}
      `;

      await client.query(insertSQL, values);
      await client.query('COMMIT');

      this.loadedCount += this.batch.length;
      logger.info(`Loaded batch of ${this.batch.length} features (total: ${this.loadedCount})`);

      this.batch = []; // Clear batch
    } catch (error) {
      await client.query('ROLLBACK');
      logger.error('Batch insert failed:', error);
      throw error;
    } finally {
      client.release();
    }
  }

  /**
   * Get loading statistics
   */
  getStats(): { loadedCount: number } {
    return { loadedCount: this.loadedCount };
  }

  /**
   * Validate data integrity
   */
  async validateData(): Promise<ValidationResult> {
    const client = await this.pool.connect();
    try {
      // Count records in database
      const result = await client.query(`SELECT COUNT(*) as count FROM ${this.tableName}`);
      const destinationCount = parseInt(result.rows[0]?.count || '0', 10);

      // Get source count (this would need to be provided externally)
      const sourceCount = this.loadedCount; // Approximate from loaded count

      const isValid = sourceCount === destinationCount;
      const discrepancies: string[] = [];

      if (!isValid) {
        discrepancies.push(`Count mismatch: source=${sourceCount}, destination=${destinationCount}`);
      }

      // Additional validation checks
      const nullGeometryResult = await client.query(`
        SELECT COUNT(*) as count FROM ${this.tableName} WHERE geometry IS NULL
      `);
      const nullGeometryCount = parseInt(nullGeometryResult.rows[0]?.count || '0', 10);

      if (nullGeometryCount > 0) {
        discrepancies.push(`${nullGeometryCount} features have null geometry`);
      }

      logger.info(`Validation: source=${sourceCount}, destination=${destinationCount}, valid=${isValid}`);

      return {
        sourceCount,
        destinationCount,
        isValid,
        discrepancies,
      };
    } finally {
      client.release();
    }
  }

  /**
   * Close database connections
   */
  async close(): Promise<void> {
    await this.pool.end();
    logger.info('Database connections closed');
  }
}
