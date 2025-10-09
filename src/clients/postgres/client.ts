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
          attributes JSONB NOT NULL,
          
          -- Individual attribute columns with proper types
          msoid INTEGER,
          topoid BIGINT,
          enddate BIGINT,
          objectid INTEGER,
          urbanity VARCHAR(10),
          relevance INTEGER,
          shapeuuid UUID,
          startdate BIGINT,
          centroidid INTEGER,
          changetype VARCHAR(10),
          createdate BIGINT,
          lastupdate BIGINT,
          generalname TEXT,
          classsubtype INTEGER,
          processstate VARCHAR(50),
          objectmoddate BIGINT,
          featuremoddate BIGINT,
          generalnameoid INTEGER,
          alternativelabel TEXT,
          verticalaccuracy NUMERIC,
          capturemethodcode INTEGER,
          capturesourcecode INTEGER,
          operationalstatus INTEGER,
          buildingcomplextype INTEGER,
          planimetricaccuracy NUMERIC,
          featurereliabilitydate BIGINT,
          attributereliabilitydate BIGINT
        );
      `);

        await client.query(
          `CREATE INDEX idx_${this.tableName}_geometry ON ${this.tableName} USING GIST (geometry);`
        );
        await client.query(
          `CREATE INDEX idx_${this.tableName}_attributes ON ${this.tableName} USING GIN (attributes);`
        );
        
        // Add indexes for commonly queried individual attribute columns
        await client.query(
          `CREATE INDEX idx_${this.tableName}_objectid ON ${this.tableName} (objectid);`
        );
        await client.query(
          `CREATE INDEX idx_${this.tableName}_generalname ON ${this.tableName} (generalname);`
        );
        await client.query(
          `CREATE INDEX idx_${this.tableName}_operationalstatus ON ${this.tableName} (operationalstatus);`
        );
        await client.query(
          `CREATE INDEX idx_${this.tableName}_urbanity ON ${this.tableName} (urbanity);`
        );
        await client.query(
          `CREATE INDEX idx_${this.tableName}_classsubtype ON ${this.tableName} (classsubtype);`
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
      // 6 original columns + 26 attribute columns = 32 total columns (id is auto-generated)
      // Actually 33 columns in the INSERT statement
      const columnsPerFeature = 33;
      const placeholders = features.map((_, i) => {
        const offset = i * columnsPerFeature;
        const params = Array.from({ length: columnsPerFeature }, (_, j) => `$${offset + j + 1}`);
        return `(${params.join(', ')})`;
      });

      features.forEach(({ attributes, geometry, metadata }) => {
        const attrs = attributes as any;
        values.push(
          // Original columns (6)
          JSON.stringify(attributes),
          geometry,
          metadata.source_url,
          metadata.ingestion_timestamp,
          metadata.original_crs,
          metadata.transformed_crs,
          
          // Individual attribute columns (26)
          attrs.msoid || null,
          attrs.topoid || null,
          attrs.enddate || null,
          attrs.objectid || null,
          attrs.urbanity || null,
          attrs.relevance || null,
          attrs.shapeuuid || null,
          attrs.startdate || null,
          attrs.centroidid || null,
          attrs.changetype || null,
          attrs.createdate || null,
          attrs.lastupdate || null,
          attrs.generalname || null,
          attrs.classsubtype || null,
          attrs.processstate || null,
          attrs.objectmoddate || null,
          attrs.featuremoddate || null,
          attrs.generalnameoid || null,
          attrs.alternativelabel || null,
          attrs.verticalaccuracy || null,
          attrs.capturemethodcode || null,
          attrs.capturesourcecode || null,
          attrs.operationalstatus || null,
          attrs.buildingcomplextype || null,
          attrs.planimetricaccuracy || null,
          attrs.featurereliabilitydate || null,
          attrs.attributereliabilitydate || null
        );
      });

      await client.query(
        `INSERT INTO ${this.tableName} (
          attributes, geometry, source_url, ingestion_timestamp, original_crs, transformed_crs,
          msoid, topoid, enddate, objectid, urbanity, relevance, shapeuuid, startdate,
          centroidid, changetype, createdate, lastupdate, generalname, classsubtype,
          processstate, objectmoddate, featuremoddate, generalnameoid, alternativelabel,
          verticalaccuracy, capturemethodcode, capturesourcecode, operationalstatus,
          buildingcomplextype, planimetricaccuracy, featurereliabilitydate, attributereliabilitydate
        ) VALUES ${placeholders.join(", ")}`,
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
