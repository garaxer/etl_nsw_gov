import { Pool, type PoolClient } from "pg";
import type { TransformedFeature, ValidationResult, DatabaseConfig } from "../../types/index";
import { logger } from "../../utils/logger";

/**
 * PostgreSQL/PostGIS database client
 */
export class PostgresClient {
  private readonly pool: Pool;
  private readonly tableName = "nsw_features_of_interest";

  constructor(config: DatabaseConfig) {
    // Handle SSL configuration for AWS RDS and other cloud providers
    // Map configuration properties to pg library expectations
    const poolConfig = {
      host: config.host,
      port: config.port,
      database: config.database,
      user: config.user,
      password: config.password,
      // Override SSL configuration to handle certificate issues
      ssl: config.ssl ? {
        rejectUnauthorized: false // This fixes UNABLE_TO_GET_ISSUER_CERT_LOCALLY
      } : false,
      // Pool configuration
      min: config.pool?.min || 2,
      max: config.pool?.max || 10,
    };
    
    this.pool = new Pool(poolConfig);
    logger.info(`PostgreSQL pool created with SSL: ${config.ssl ? 'enabled (rejectUnauthorized: false)' : 'disabled'}`);
  }

  async initSchema(): Promise<void> {
    try {
      const client = await this.getClient();
      try {
        await client.query("CREATE EXTENSION IF NOT EXISTS postgis;");
        await client.query(`DROP TABLE IF EXISTS ${this.tableName};`);

        await client.query(`
        CREATE TABLE ${this.tableName} (
          id SERIAL PRIMARY KEY,
          geometry GEOMETRY(POINT, 4326),
          source_url TEXT NOT NULL,
          ingestion_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
          original_crs TEXT NOT NULL,
          transformed_crs TEXT,
          attributes JSONB NOT NULL
        );
      `);

        await client.query(
          `CREATE INDEX idx_${this.tableName}_geometry ON ${this.tableName} USING GIST (geometry);`
        );
        await client.query(
          `CREATE INDEX idx_${this.tableName}_attributes ON ${this.tableName} USING GIN (attributes);`
        );

        logger.info(`Schema initialized: ${this.tableName}`);
      } finally {
        client.release();
      }
    } catch (error) {
      logger.error("Error initializing database schema", { error });
      throw error;
    }
  }

  async insertBatch(features: TransformedFeature[]): Promise<void> {
    if (!features.length) return;

    const client = await this.getClient();
    try {
      await client.query("BEGIN");

      const values: any[] = [];
      const placeholders = features.map((_, i) => {
        const offset = i * 6;
        return `($${offset + 1}, ST_GeomFromGeoJSON($${offset + 2}), $${
          offset + 3
        }, $${offset + 4}, $${offset + 5}, $${offset + 6})`;
      });

      features.forEach(({ attributes, geometry, metadata }) => {
        values.push(
          JSON.stringify(attributes),
          geometry, // Now contains GeoJSON string instead of WKT
          metadata.source_url,
          metadata.ingestion_timestamp,
          metadata.original_crs,
          metadata.transformed_crs
        );
      });

      await client.query(
        `INSERT INTO ${
          this.tableName
        } (attributes, geometry, source_url, ingestion_timestamp, original_crs, transformed_crs) VALUES ${placeholders.join(
          ", "
        )}`,
        values
      );

      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }

  async getCount(): Promise<number> {
    const client = await this.getClient();
    try {
      const result = await client.query(
        `SELECT COUNT(*) as count FROM ${this.tableName}`
      );
      return parseInt(result.rows[0]?.count ?? "0", 10);
    } finally {
      client.release();
    }
  }

  async validateData(sourceCount: number): Promise<ValidationResult> {
    const client = await this.getClient();
    try {
      const destinationCount = await this.getCount();
      const nullGeometryResult = await client.query(
        `SELECT COUNT(*) as count FROM ${this.tableName} WHERE geometry IS NULL`
      );
      const nullGeometryCount = parseInt(
        nullGeometryResult.rows[0]?.count ?? "0",
        10
      );

      const discrepancies: string[] = [];
      if (sourceCount !== destinationCount) {
        discrepancies.push(
          `Count mismatch: source=${sourceCount}, destination=${destinationCount}`
        );
      }
      if (nullGeometryCount > 0) {
        discrepancies.push(`${nullGeometryCount} features have null geometry`);
      }

      return {
        sourceCount,
        destinationCount,
        isValid: discrepancies.length === 0,
        discrepancies,
      };
    } finally {
      client.release();
    }
  }

  async close(): Promise<void> {
    await this.pool.end();
  }

  async getClient(): Promise<PoolClient> {
    return this.pool.connect();
  }
}
