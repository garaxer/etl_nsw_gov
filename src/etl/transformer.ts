import { Transform } from 'stream';
import proj4 from 'proj4';
import { point } from '@turf/turf';
import type { ESRIFeature, TransformedFeature } from '../types/index.js';
import { logger } from '../utils/logger.js';
import { appConfig } from '../config/index.js';

/**
 * Streaming transformer for geospatial features
 * Converts ESRI geometry to WKT and reprojects coordinates
 */
export class GeospatialTransformer extends Transform {
  private readonly sourceCRS: string;
  private readonly targetCRS: string;
  private readonly sourceUrl: string;
  private transformedCount = 0;

  constructor() {
    super({ objectMode: true });
    const config = appConfig.transform;
    this.sourceCRS = config.sourceCRS || 'EPSG:4326';
    this.targetCRS = config.targetCRS;
    this.sourceUrl = appConfig.source.url;

    // Define CRS projections
    this.initializeProjections();
  }

  /**
   * Initialize proj4 projections
   */
  private initializeProjections(): void {
    // GDA2020 / MGA zones (EPSG:7844-7859)
    if (this.targetCRS === 'EPSG:7844') {
      proj4.defs(this.targetCRS, '+proj=longlat +ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +no_defs');
    }

    // WGS84 (default source)
    if (this.sourceCRS === 'EPSG:4326') {
      proj4.defs(this.sourceCRS, '+proj=longlat +datum=WGS84 +no_defs');
    }

    logger.info(`Projection setup: ${this.sourceCRS} -> ${this.targetCRS}`);
  }

  /**
   * Transform stream implementation
   */
  _transform(
    feature: ESRIFeature,
    encoding: BufferEncoding,
    callback: (error?: Error | null, data?: TransformedFeature) => void,
  ): void {
    try {
      const transformed = this.transformFeature(feature);
      this.transformedCount++;

      if (this.transformedCount % 100 === 0) {
        logger.info(`Transformed ${this.transformedCount} features`);
      }

      callback(null, transformed);
    } catch (error) {
      logger.error('Transform error:', error);
      callback(error as Error);
    }
  }

  /**
   * Transform a single ESRI feature
   */
  private transformFeature(feature: ESRIFeature): TransformedFeature {
    const { geometry, attributes } = feature;

    // Convert ESRI point geometry to coordinates
    let coordinates: [number, number] = [geometry.x, geometry.y];

    // Reproject if needed
    if (this.sourceCRS !== this.targetCRS) {
      coordinates = this.reprojectCoordinates(coordinates);
    }

    // Create WKT Point geometry
    const wktGeometry = `POINT(${coordinates[0]} ${coordinates[1]})`;

    // Build transformed feature
    const transformedFeature: TransformedFeature = {
      geometry: wktGeometry,
      attributes: this.sanitizeAttributes(attributes),
      metadata: {
        source_url: this.sourceUrl,
        ingestion_timestamp: new Date(),
        original_crs: this.sourceCRS,
        transformed_crs: this.targetCRS !== this.sourceCRS ? this.targetCRS : undefined,
      },
    };

    return transformedFeature;
  }

  /**
   * Reproject coordinates using proj4
   */
  private reprojectCoordinates(coordinates: [number, number]): [number, number] {
    try {
      const [x, y] = proj4(this.sourceCRS, this.targetCRS, coordinates);
      return [x, y];
    } catch (error) {
      logger.warn(`Reprojection failed for coordinates ${coordinates}:`, error);
      return coordinates; // Return original if reprojection fails
    }
  }

  /**
   * Sanitize attributes for database insertion
   */
  private sanitizeAttributes(attributes: Record<string, unknown>): Record<string, unknown> {
    const sanitized: Record<string, unknown> = {};

    for (const [key, value] of Object.entries(attributes)) {
      // Convert null to actual null
      if (value === null || value === undefined) {
        sanitized[key] = null;
      }
      // Handle empty strings
      else if (typeof value === 'string' && value.trim() === '') {
        sanitized[key] = null;
      }
      // Handle numbers
      else if (typeof value === 'number' && !isNaN(value)) {
        sanitized[key] = value;
      }
      // Handle strings
      else if (typeof value === 'string') {
        sanitized[key] = value.trim();
      }
      // Handle booleans
      else if (typeof value === 'boolean') {
        sanitized[key] = value;
      }
      // Convert everything else to string
      else {
        sanitized[key] = String(value);
      }
    }

    return sanitized;
  }

  /**
   * Get transformation statistics
   */
  getStats(): { transformedCount: number } {
    return { transformedCount: this.transformedCount };
  }
}
