/**
 * ESRI service URL builder utility
 * 
 * Examples:
 * - Query with pagination: buildQueryUrl({ resultOffset: 2, resultRecordCount: 2, outSR: '4326' })
 *   -> "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&f=json&resultOffset=2&resultRecordCount=2&outSR=4326&returnGeometry=true"
 * 
 * - Count query: buildCountUrl()
 *   -> "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&f=json&returnCountOnly=true"
 * 
 * - Service info: buildServiceInfoUrl()
 *   -> "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3?f=json"
 */
export class ESRIUrlBuilder {
  private baseUrl: string;

  constructor(baseUrl: string) {
    this.baseUrl = baseUrl.replace(/\/$/, ''); // Remove trailing slash
  }

  /**
   * Build query URL for fetching features
   */
  buildQueryUrl(params: {
    where?: string;
    outFields?: string;
    returnGeometry?: boolean;
    resultOffset?: number;
    resultRecordCount?: number;
    outSR?: string;
    returnCountOnly?: boolean;
  } = {}): string {
    const searchParams = new URLSearchParams({
      where: params.where ?? '1=1',
      f: 'json',
    });

    // Only add parameters if they're explicitly provided
    if (params.outFields) searchParams.set('outFields', params.outFields);
    if (params.returnGeometry !== undefined) searchParams.set('returnGeometry', params.returnGeometry.toString());
    if (params.resultOffset !== undefined) searchParams.set('resultOffset', params.resultOffset.toString());
    if (params.resultRecordCount !== undefined) searchParams.set('resultRecordCount', params.resultRecordCount.toString());
    if (params.outSR) searchParams.set('outSR', params.outSR);
    if (params.returnCountOnly) searchParams.set('returnCountOnly', 'true');

    return `${this.baseUrl}/query?${searchParams.toString()}`;
  }

  /**
   * Build service info URL
   */
  buildServiceInfoUrl(): string {
    return `${this.baseUrl}?f=json`;
  }

  /**
   * Build count URL for getting total feature count
   */
  buildCountUrl(where = '1=1'): string {
    return this.buildQueryUrl({
      where,
      returnCountOnly: true,
    });
  }

  /**
   * Build paginated query URL with geometry and specific CRS
   */
  buildPaginatedUrl(offset: number, recordCount: number, outSR = '4326'): string {
    return this.buildQueryUrl({
      outFields: '*',
      returnGeometry: true,
      resultOffset: offset,
      resultRecordCount: recordCount,
      outSR,
    });
  }
}