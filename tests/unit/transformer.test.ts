import { GeospatialTransformer } from '../../src/etl/transformer.js';
import type { ESRIFeature } from '../../src/types/index.js';

// Mock the config to avoid loading actual config during tests
jest.mock('../../src/config/index.js', () => ({
  appConfig: {
    transform: {
      sourceCRS: 'EPSG:4326',
      targetCRS: 'EPSG:7844',
    },
    source: {
      url: 'https://test.example.com/service',
    },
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

  it('should transform ESRI feature to WKT format', (done) => {
    const mockFeature: ESRIFeature = {
      attributes: {
        name: 'Test Feature',
        category: 'Landmark',
        id: 123,
      },
      geometry: {
        x: 151.2093,
        y: -33.8688,
        spatialReference: {
          wkid: 4326,
        },
      },
    };

    transformer.on('data', (transformedFeature) => {
      expect(transformedFeature.geometry).toMatch(/^POINT\(/);
      expect(transformedFeature.attributes.name).toBe('Test Feature');
      expect(transformedFeature.metadata.source_url).toBe('https://test.example.com/service');
      expect(transformedFeature.metadata.original_crs).toBe('EPSG:4326');
      done();
    });

    transformer.write(mockFeature);
    transformer.end();
  });

  it('should handle null and undefined attribute values', (done) => {
    const mockFeature: ESRIFeature = {
      attributes: {
        name: null,
        description: undefined,
        emptyString: '',
        validValue: 'test',
      },
      geometry: {
        x: 151.0,
        y: -33.0,
        spatialReference: {
          wkid: 4326,
        },
      },
    };

    transformer.on('data', (transformedFeature) => {
      expect(transformedFeature.attributes.name).toBeNull();
      expect(transformedFeature.attributes.description).toBeNull();
      expect(transformedFeature.attributes.emptyString).toBeNull();
      expect(transformedFeature.attributes.validValue).toBe('test');
      done();
    });

    transformer.write(mockFeature);
    transformer.end();
  });

  it('should provide transformation statistics', () => {
    const stats = transformer.getStats();
    expect(stats).toHaveProperty('transformedCount');
    expect(typeof stats.transformedCount).toBe('number');
  });
});
