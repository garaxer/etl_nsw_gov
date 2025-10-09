import { GeospatialTransformer } from '../../src/etl/transformer';
import type { ESRIFeature } from '../../src/types/index';
import { CRS } from '../../src/constants/index';
import * as webMercatorResponse from '../examples/response-3857.json';
import * as gda2020Response from '../examples/response-7844.json';

jest.mock('../../src/config/index', () => ({
  appConfig: {
    transform: { targetCRS: 'EPSG:7844', requestedCRS: 'EPSG:3857' },
    source: { url: 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3' },
  },
}));

describe('Coordinate Transformation', () => {
  let transformer: GeospatialTransformer;
  beforeEach(() => transformer = new GeospatialTransformer());
  afterEach(() => transformer.destroy());

  it('should transform Web Mercator to GDA2020', (done) => {
    const webMercatorFeature: ESRIFeature = {
      attributes: { generalname: 'ST MARIA GORETTI CHURCH' },
      geometry: { x: 15812247.4433, y: -4041116.6042 },
    };

    const expectedGDA2020 = gda2020Response.features[0]?.geometry;

    // Simulate the extractor setting the response spatial reference
    transformer.setResponseSpatialReference({ wkid: 102100, latestWkid: 3857 });

    transformer.on('data', (transformed) => {
      const geoJson = JSON.parse(transformed.geometry);
      expect(geoJson.coordinates[0]).toBeCloseTo(expectedGDA2020!.x, 3);
      expect(geoJson.coordinates[1]).toBeCloseTo(expectedGDA2020!.y, 3);
      expect(transformed.metadata.original_crs).toBe(CRS.WEB_MERCATOR);
      expect(transformed.metadata.transformed_crs).toBe(CRS.GDA2020);
      done();
    });

    transformer.write(webMercatorFeature);
    transformer.end();
  });
});