-- Count total features in the database
SELECT COUNT(*) AS total_features FROM nsw_features;

-- Count distinct object IDs to ensure uniqueness
SELECT COUNT(DISTINCT objectid) AS distinct_object_ids FROM nsw_features;

-- Count features with NULL geometry
SELECT COUNT(*) AS null_geometry_count FROM nsw_features WHERE geometry IS NULL;

-- Validate feature counts against the source
-- Replace <source_count> with the actual count from the API - https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&returnCountOnly=true&f=json
SELECT 
    (SELECT COUNT(*) FROM nsw_features) AS loaded_count,
    <source_count> AS source_count,
    <source_count> - (SELECT COUNT(*) FROM nsw_features) AS discrepancy;

-- Analyze geometry types (if mixed geometries exist)
SELECT ST_GeometryType(geometry) AS geometry_type, COUNT(*)
FROM nsw_features
GROUP BY ST_GeometryType(geometry)
ORDER BY COUNT(*) DESC;

-- Check for duplicate object IDs (should return zero rows)
SELECT objectid, COUNT(*)
FROM nsw_features
GROUP BY objectid
HAVING COUNT(*) > 1;

-- Check ingestion timestamps for anomalies
SELECT MIN(ingestion_timestamp) AS first_ingestion,
       MAX(ingestion_timestamp) AS last_ingestion
FROM nsw_features;