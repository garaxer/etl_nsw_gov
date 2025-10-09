import { ESRIUrlBuilder } from '../../src/utils/url-builder';

describe('ESRIUrlBuilder', () => {
  const baseUrl = 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3';
  const builder = new ESRIUrlBuilder(baseUrl);

  it('should build query URLs with various parameters', () => {
    // Basic query
    expect(builder.buildQueryUrl()).toBe(`${baseUrl}/query?where=1%3D1&f=json`);
    
    // With pagination and geometry
    const paginatedUrl = builder.buildQueryUrl({ resultOffset: 2, resultRecordCount: 2, outSR: '4326', returnGeometry: true });
    expect(paginatedUrl).toContain('resultOffset=2');
    expect(paginatedUrl).toContain('outSR=4326');
    
    // Custom where clause
    expect(builder.buildQueryUrl({ where: 'category=Religious' })).toContain('where=category%3DReligious');
  });

  it('should build utility URLs', () => {
    expect(builder.buildServiceInfoUrl()).toBe(`${baseUrl}?f=json`);
    expect(builder.buildCountUrl()).toBe(`${baseUrl}/query?where=1%3D1&f=json&returnCountOnly=true`);
    
    const paginatedUrl = builder.buildPaginatedUrl(10, 100);
    expect(paginatedUrl).toContain('resultOffset=10');
    expect(paginatedUrl).toContain('resultRecordCount=100');
  });
});