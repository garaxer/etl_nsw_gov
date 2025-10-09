import { GeospatialTransformer } from '../../src/etl/transformer';
import type { ESRIFeature } from '../../src/types/index';

// Mock the config for GDA2020 transformation
jest.mock('../../src/config/index', () => ({
  appConfig: {
    transform: { targetCRS: 'EPSG:7844', requestedCRS: 'EPSG:4326' },
    source: { url: 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3' },
  },
}));

describe('GeospatialTransformer', () => {
  let transformer: GeospatialTransformer;

  beforeEach(() => {
    transformer = new GeospatialTransformer();
  });

  afterEach(() => {
    transformer.destroy();
  });

  const testFeatures = [
    {
      name: 'ST MARIA GORETTI CHURCH',
      input: {
        attributes: { generalname: 'ST MARIA GORETTI CHURCH', category: 'Religious', objectid: 1 },
        geometry: { x: 142.04063906260185, y: -34.094207743369019 },
      },
      expectedCoords: [142.04, -34.09],
      expectedCRS: 'EPSG:7844',
    },
    {
      name: 'DARETON POST OFFICE',
      input: {
        attributes: { generalname: 'DARETON POST OFFICE', category: 'Government', objectid: 2 },
        geometry: { x: 142.0406, y: -34.0942 },
      },
      expectedCoords: [142.04, -34.09],
      expectedCRS: 'EPSG:7844',
    },
  ];

  it.each(testFeatures)('should transform $name to GDA2020 GeoJSON format', 
    ({ input, expectedCoords, expectedCRS }, done) => {
      // Set spatial reference before transforming
      transformer.setResponseSpatialReference({ wkid: 4326 });
      
      transformer.on('data', (transformed) => {
        const geoJson = JSON.parse(transformed.geometry);
        
        expect(geoJson.type).toBe('Point');
        expect(geoJson.coordinates[0]).toBeCloseTo(expectedCoords[0]!, 1);
        expect(geoJson.coordinates[1]).toBeCloseTo(expectedCoords[1]!, 1);
        expect(transformed.metadata.original_crs).toBe('EPSG:4326');
        expect(transformed.metadata.transformed_crs).toBe(expectedCRS);
        expect(transformed.attributes.generalname).toBe(input.attributes.generalname);
        done();
      });

      transformer.write(input as ESRIFeature);
      transformer.end();
    }
  );

  const sanitizationCases = [
    { input: null, expected: null, name: 'null values' },
    { input: undefined, expected: null, name: 'undefined values' },
    { input: '', expected: null, name: 'empty strings' },
    { input: '  ', expected: null, name: 'whitespace-only strings' },
    { input: ' test ', expected: 'test', name: 'trimmed strings' },
    { input: 42, expected: 42, name: 'numbers' },
    { input: true, expected: true, name: 'booleans' },
    { input: { obj: 'val' }, expected: '[object Object]', name: 'objects as strings' },
  ] as const;

  it.each(sanitizationCases)('should sanitize $name correctly', 
    ({ input, expected }, done) => {
      const mockFeature: ESRIFeature = {
        attributes: { testField: input },
        geometry: { x: 151.0, y: -33.0 },
      };

      transformer.setResponseSpatialReference({ wkid: 4326 });

      transformer.on('data', (transformed) => {
        expect(transformed.attributes.testField).toEqual(expected);
        done();
      });

      transformer.write(mockFeature);
      transformer.end();
    }
  );

  it('should provide transformation statistics', () => {
    const stats = transformer.getStats();
    expect(stats).toEqual({ transformedCount: 0 });
  });

  it('should handle reprojection failures gracefully', (done) => {
    // Test with invalid coordinates that might cause proj4 to fail
    const mockFeature: ESRIFeature = {
      attributes: { generalname: 'TEST LOCATION' },
      geometry: { x: 999999, y: 999999 },
    };

    transformer.setResponseSpatialReference({ wkid: 4326 });

    transformer.on('data', (transformed) => {
      const geoJson = JSON.parse(transformed.geometry);
      // Should fallback to original coordinates if reprojection fails
      expect(geoJson.coordinates).toEqual([999999, 999999]);
      done();
    });

    transformer.write(mockFeature);
    transformer.end();
  });

  it('should transform coordinates and sanitize attributes', (done) => {
    const testFeature: ESRIFeature = {
      attributes: { generalname: 'TEST CHURCH', category: 'Religious', objectid: 1, unwanted: null },
      geometry: { x: 142.04, y: -34.09 },
    };

    // Simulate the extractor setting the response spatial reference
    transformer.setResponseSpatialReference({ wkid: 4326 });

    transformer.on('data', (result) => {
      const geom = JSON.parse(result.geometry);
      expect(geom.type).toBe('Point');
      expect(geom.coordinates).toHaveLength(2);
      expect(result.attributes.generalname).toBe('TEST CHURCH');
      expect(result.attributes.unwanted).toBeNull();
      expect(result.metadata.transformed_crs).toBe('EPSG:7844');
      done();
    });

    transformer.write(testFeature);
    transformer.end();
  });
});
