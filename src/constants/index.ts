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