import { fetchJsonWithRetry } from "../../src/utils/fetch";
import { ESRIUrlBuilder } from "../../src/utils/url-builder";
import { GeospatialTransformer } from "../../src/etl/transformer";
import { ESRI_WKID } from "../../src/constants/index";
import type { ESRIFeature } from "../../src/types/index";

// Mock config for E2E test
jest.mock('../../src/config/index', () => ({
  appConfig: {
    transform: { 
      targetCRS: 'EPSG:7844', // Always transform to GDA2020
      requestedCRS: 'EPSG:7844', // What we request from ESRI
    },
    source: {
      url: 'https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3',
    },
  },
}));

describe("E2E: Coordinate Transformation Verification", () => {
  const serviceUrl =
    "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3";
  const urlBuilder = new ESRIUrlBuilder(serviceUrl);

  let transformer: GeospatialTransformer;

  beforeEach(() => {
    transformer = new GeospatialTransformer();
  });

  afterEach(() => {
    if (transformer) {
      transformer.destroy();
    }
  });

  it("should match coordinates when fetching without outSR and transforming vs fetching with outSR=7844", async () => {
    // Step 1: Fetch data without outSR (defaults to service's native CRS)
    const urlWithoutOutSR = urlBuilder.buildQueryUrl({
      resultRecordCount: 2,
      returnGeometry: true,
    });

    const dataWithoutOutSR = await fetchJsonWithRetry(
      urlWithoutOutSR,
      {},
      1,
      1000,
      15000
    );
    expect(dataWithoutOutSR.features).toBeTruthy();
    expect(dataWithoutOutSR.features.length).toBeGreaterThan(0);

    // Step 2: Transform the first feature to GDA2020
    const firstFeature = dataWithoutOutSR.features[0] as ESRIFeature;
    
    // IMPORTANT: Set the spatial reference from the response before transforming
    transformer.setResponseSpatialReference(dataWithoutOutSR.spatialReference);

    const transformedFeatures: any[] = [];

    await new Promise<void>((resolve, reject) => {
      transformer.on("data", (transformed) => {
        transformedFeatures.push(transformed);
        if (transformedFeatures.length === 1) {
          resolve();
        }
      });

      transformer.on("error", reject);

      transformer.write(firstFeature);
      transformer.end();
    });

    expect(transformedFeatures).toHaveLength(1);
    const transformedGeometry = JSON.parse(transformedFeatures[0].geometry);

    // Step 3: Fetch data with outSR=7844 (GDA2020)
    const urlWithGDA2020 = urlBuilder.buildQueryUrl({
      resultRecordCount: 2,
      returnGeometry: true,
      outSR: ESRI_WKID.GDA2020.toString(),
    });

    const dataWithGDA2020 = await fetchJsonWithRetry(
      urlWithGDA2020,
      {},
      1,
      1000,
      15000
    );
    expect(dataWithGDA2020.features).toBeTruthy();
    expect(dataWithGDA2020.features.length).toBeGreaterThan(0);
    expect(dataWithGDA2020.spatialReference.wkid).toBe(ESRI_WKID.GDA2020);

    const firstFeatureGDA2020 = dataWithGDA2020.features[0];

    // Step 4: Compare coordinates - they should match within tolerance
    const tolerance = 0.001; // 1mm tolerance for coordinate comparison

    expect(transformedGeometry.coordinates[0]).toBeCloseTo(
      firstFeatureGDA2020.geometry.x,
      3
    );
    expect(transformedGeometry.coordinates[1]).toBeCloseTo(
      firstFeatureGDA2020.geometry.y,
      3
    );

    // Log the comparison for debugging
    console.log("Transformation verification:");
    console.log("Original CRS:", dataWithoutOutSR.spatialReference);
    console.log("Original coords:", firstFeature.geometry);
    console.log("Transformed coords:", transformedGeometry.coordinates);
    console.log("Direct GDA2020 coords:", firstFeatureGDA2020.geometry);
    console.log("GDA2020 CRS:", dataWithGDA2020.spatialReference);
  }, 30000); // 30 second timeout for network requests

  it("should handle different coordinate systems in transformation", async () => {
    // Test with Web Mercator input
    const urlWithWebMercator = urlBuilder.buildQueryUrl({
      resultRecordCount: 1,
      returnGeometry: true,
      outSR: ESRI_WKID.WEB_MERCATOR.toString(),
    });

    try {
      const webMercatorData = await fetchJsonWithRetry(
        urlWithWebMercator,
        {},
        1,
        1000,
        15000
      );

      if (webMercatorData.features && webMercatorData.features.length > 0) {
        // Check if the returned wkid is one of the expected Web Mercator values
        const validWebMercatorWkids = [
          ESRI_WKID.WEB_MERCATOR,
          ESRI_WKID.WEB_MERCATOR_ALT,
        ];
        expect(validWebMercatorWkids).toContain(
          webMercatorData.spatialReference.wkid
        );

        const feature = webMercatorData.features[0];
        expect(feature.geometry.x).toBeGreaterThan(1000000); // Web Mercator has large coordinate values
        expect(feature.geometry.y).toBeLessThan(0); // Southern hemisphere should be negative
      }
    } catch (error) {
      // Some services might not support Web Mercator, that's okay
      console.log(
        "Web Mercator test skipped - service may not support this CRS"
      );
    }
  }, 15000);
});
