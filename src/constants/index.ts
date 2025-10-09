/**
 * Coordinate Reference System constants
 */
export const CRS = {
  WGS84: 'EPSG:4326',
  GDA2020: 'EPSG:7844',
  WEB_MERCATOR: 'EPSG:3857', // default
} as const;

/**
 * ESRI WKID constants
 */
export const ESRI_WKID = {
  WGS84: 4326,
  GDA2020: 7844,
  WEB_MERCATOR: 102100,
  WEB_MERCATOR_ALT: 3857,
} as const;

/**
 * Default batch sizes and limits
 */
export const BATCH = {
  DEFAULT_SIZE: 1000,
  MAX_SIZE: 2000,
  MIN_SIZE: 10,
} as const;

/**
 * Retry configuration
 */
export const RETRY = {
  MAX_ATTEMPTS: 3,
  DEFAULT_DELAY: 1000,
  TIMEOUT: 30000,
} as const;