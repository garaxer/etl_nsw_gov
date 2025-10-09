import { Transform } from 'stream';
import proj4 from 'proj4';
import type { ESRIFeature, TransformedFeature } from '../types/index';
import { logger } from '../utils/logger';
import { appConfig } from '../config/index';
import { CRS } from '../constants/index';

/**
 * Streaming transformer for geospatial features from ESRI to GeoJSON format
 * 
 * Handles coordinate system transformations, geometry conversion, and attribute sanitization.
 * Supports reprojection from various input CRS to GDA2020 (EPSG:7844) or other target systems.
 * 
 * @example
 * ```typescript
 * const transformer = new GeospatialTransformer();
 * 
 * // Set up streaming pipeline
 * extractor.pipe(transformer).pipe(loader);
 * 
 * // Monitor transformation progress
 * const stats = transformer.getStats();
 * console.log(`Transformed ${stats.transformedCount} features`);
 * ```
 */
export class GeospatialTransformer extends Transform {
  private readonly sourceCRS: string;
  private readonly targetCRS: string;
  private readonly sourceUrl: string;
  private transformedCount = 0;

  /**
   * Creates a new GeospatialTransformer instance
   * 
   * Initializes coordinate reference systems and projection definitions.
   * Uses configuration from appConfig for source/target CRS settings.
   */
  constructor() {
    super({ objectMode: true });
    const { transform, source } = appConfig;
    this.sourceCRS = transform.sourceCRS ?? CRS.WGS84;
    this.targetCRS = transform.targetCRS;
    this.sourceUrl = source.url;
    this.initProjections();
  }

  /**
   * Initialize proj4 projection definitions for coordinate transformations
   * 
   * Sets up commonly used coordinate reference systems:
   * - EPSG:7844 (GDA2020) - Australian Geodetic Datum 2020
   * - EPSG:4326 (WGS84) - World Geodetic System 1984
   * 
   * @private
   */
  private initProjections(): void {
    const projDefs = {
      [CRS.GDA2020]: '+proj=longlat +ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +no_defs',
      [CRS.WGS84]: '+proj=longlat +datum=WGS84 +no_defs',
      [CRS.WEB_MERCATOR]: '+proj=merc +a=6378137 +b=6378137 +lat_ts=0.0 +lon_0=0.0 +x_0=0.0 +y_0=0 +k=1.0 +units=m +nadgrids=@null +wktext +no_defs',
    };

    Object.entries(projDefs).forEach(([crs, def]) => proj4.defs(crs, def));
    logger.info(`Projection: ${this.sourceCRS} -> ${this.targetCRS}`);
  }

  /**
   * Transform stream implementation - processes individual ESRI features
   * 
   * @param feature - ESRI feature with geometry and attributes
   * @param _ - Encoding parameter (unused in object mode)
   * @param callback - Callback to emit transformed feature or error
   * 
   * @private
   */
  _transform(feature: ESRIFeature, _: BufferEncoding, callback: (error?: Error | null, data?: TransformedFeature) => void): void {
    try {
      const transformed = this.transformFeature(feature);
      if (++this.transformedCount % 100 === 0) {
        logger.info(`Transformed ${this.transformedCount} features`);
      }
      callback(null, transformed);
    } catch (error) {
      callback(error as Error);
    }
  }

  /**
   * Transform a single ESRI feature to GeoJSON format with metadata
   * 
   * Performs the following transformations:
   * 1. Coordinate reprojection (if source != target CRS)
   * 2. Geometry conversion from ESRI Point to GeoJSON Point
   * 3. Attribute sanitization and normalization
   * 4. Metadata addition (source URL, timestamp, CRS info)
   * 
   * @param feature - Input ESRI feature
   * @returns Transformed feature with GeoJSON geometry and metadata
   * 
   * @private
   */
  private transformFeature({ geometry, attributes }: ESRIFeature): TransformedFeature {
    const coords = this.reprojectIfNeeded([geometry.x, geometry.y]);
    
    // Create GeoJSON Point geometry instead of WKT
    const geoJsonGeometry = {
      type: 'Point' as const,
      coordinates: coords,
    };
    
    return {
      geometry: JSON.stringify(geoJsonGeometry),
      attributes: this.sanitizeAttributes(attributes),
      metadata: {
        source_url: this.sourceUrl,
        ingestion_timestamp: new Date(),
        original_crs: this.sourceCRS,
        transformed_crs: this.sourceCRS !== this.targetCRS ? this.targetCRS : undefined,
      },
    };
  }

  /**
   * Reproject coordinates if source and target CRS differ
   * 
   * Uses proj4 library for coordinate transformation. Falls back to original
   * coordinates if reprojection fails (with warning logged).
   * 
   * @param coords - Input coordinates as [x, y] (longitude, latitude)
   * @returns Reprojected coordinates or original if transformation fails
   * 
   * @example
   * ```typescript
   * // Transform from WGS84 to GDA2020
   * const gda2020Coords = this.reprojectIfNeeded([151.2093, -33.8688]);
   * ```
   * 
   * @private
   */
  private reprojectIfNeeded(coords: [number, number]): [number, number] {
    if (this.sourceCRS === this.targetCRS) return coords;
    
    try {
      return proj4(this.sourceCRS, this.targetCRS, coords);
    } catch (error) {
      logger.warn(`Reprojection failed for ${coords}:`, error);
      return coords;
    }
  }

  /**
   * Sanitize and normalize feature attributes
   * 
   * Applies consistent data cleaning rules:
   * - Converts null/undefined to null
   * - Trims whitespace from strings
   * - Converts empty strings to null
   * - Preserves numbers and booleans
   * - Converts other types to strings
   * 
   * @param attrs - Raw attribute object from ESRI feature
   * @returns Sanitized attributes ready for database storage
   * 
   * @private
   */
  private sanitizeAttributes(attrs: Record<string, unknown>): Record<string, unknown> {
    return Object.fromEntries(
      Object.entries(attrs).map(([key, value]) => [
        key,
        this.sanitizeValue(value),
      ])
    );
  }

  /**
   * Sanitize individual attribute value
   * 
   * @param value - Raw attribute value
   * @returns Sanitized value or null
   * 
   * @private
   */
  private sanitizeValue(value: unknown): unknown {
    if (value == null || (typeof value === 'string' && !value.trim())) return null;
    if (typeof value === 'string') return value.trim();
    if (typeof value === 'number' && !isNaN(value)) return value;
    if (typeof value === 'boolean') return value;
    return String(value);
  }

  /**
   * Get transformation statistics
   * 
   * @returns Object containing count of transformed features
   * 
   * @example
   * ```typescript
   * const stats = transformer.getStats();
   * console.log(`Processed ${stats.transformedCount} features`);
   * ```
   */
  getStats(): { transformedCount: number } {
    return { transformedCount: this.transformedCount };
  }
}
