# NSW Features of Interest ETL Pipeline

## Overview
This ETL pipeline extracts geospatial data from the NSW ESRI Feature Service, transforms it, and loads it into a PostgreSQL/PostGIS database. The pipeline supports both bulk and streaming modes, ensuring flexibility for different dataset sizes and operational requirements.

## Key Features
- **Data Extraction**: Retrieves geospatial data from the ESRI REST API, handling pagination and concurrency.
- **Data Transformation**: Converts ESRI geometries to PostGIS-compatible formats (WKT) and reprojects to the GDA2020 (EPSG:7844) spatial reference system.
- **Data Loading**: Inserts transformed data into a PostgreSQL/PostGIS database with spatial indexing for performance.
- **Validation**: Compares source and destination feature counts, logs discrepancies, and identifies missing object IDs.
- **Configurable**: Supports runtime configuration for CRS, batch sizes, and streaming mode.

## Pipeline Modes
1. **Bulk Mode**: Extracts all features, transforms them, and loads them in batches.
2. **Streaming Mode**: Processes features in smaller batches (extract → transform → load) to reduce memory usage and improve resilience.

## Runtime Configuration
The pipeline can be configured using command-line arguments or environment variables. Key parameters include:
- `--target-crs`: Override the target CRS (default: EPSG:7844).
- `--requested-crs`: Override the source CRS (default: EPSG:3857).
- `--stream`: Enable streaming mode.
- `--extract-batch-size`: Set the batch size for API extraction.
- `--load-batch-size`: Set the batch size for database inserts.

## Validation
Validation ensures data integrity and includes:
- Feature count comparison between source and destination.
- Logging of NULL geometries and missing object IDs.
- Generation of a `validation_report.json` file with detailed statistics.

## Deliverables
- **ETL Script**: `main.py` implements the pipeline.
- **Database Schema**: `schema.sql` defines the database structure.
- **Validation Queries**: `validation_queries.sql` contains SQL queries for data validation.
- **Validation Report**: `validation_report.json` summarizes validation results.
- **README**: Documentation for setup and usage.

## Setup Instructions
1. **Install Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```
2. **Configure Database**:
   Update `CONFIG` in `main.py` with your database credentials.
3. **Run the Pipeline**:
   ```bash
   python main.py --stream --extract-batch-size 500 --load-batch-size 250
   ```
4. **Validate Data**:
   Use the queries in `validation_queries.sql` to validate the loaded data.

## Assumptions
- The source API is stable and returns consistent data.
- The CRS transformation is accurate and does not introduce significant errors.
- The database schema matches the source schema.

## Sample Queries
- Count total features:
  ```sql
  SELECT COUNT(*) FROM nsw_features;
  ```
- Count features with NULL geometry:
  ```sql
  SELECT COUNT(*) FROM nsw_features WHERE geometry IS NULL;
  ```
- Validate feature counts:
  ```sql
  SELECT (SELECT COUNT(*) FROM nsw_features) AS loaded_count, <source_count> AS source_count;
  ```

## Future Enhancements
- Implement retry logic for database operations.
- Add support for additional geometry types.

## Conclusion
This ETL pipeline is a robust solution for integrating authoritative geospatial datasets into internal systems. It ensures data integrity, supports flexible configurations, and provides comprehensive validation capabilities.


## WKT VS GEOJSON

Now, let me explain an important technical decision we made regarding data formats.

The choice between WKT and GeoJSON significantly impacts performance and workflow:

| Feature | WKT (Well-Known Text) | GeoJSON (JSON String) |
| :--- | :--- | :--- |
| **Input Format** | Simple text string like `POINT(X Y)` | Structured JSON object with `"type"`, `"coordinates"` |
| **Required Function** | `ST_GeomFromText()` | `ST_GeomFromGeoJSON()` |
| **Attribute Handling** | Simple separate values | Direct JSON extraction with operators |
| **Complexity** | Geometry handled outside SQL | Everything handled inside SQL |
| **Bulk Loading** | Requires individual INSERT loops | Excellent with `jsonb_array_elements()` |
| **Standards** | OGC Standard | OGC Standard + JSON-native |

Here's how GeoJSON enables powerful bulk operations:

```sql
INSERT INTO nsw_features (generalname, geom)
SELECT
    -- 1. Extract the 'generalname' attribute from the 'properties' object
    (feature_object -> 'properties' ->> 'generalname') AS generalname,

    -- 2. Process the geometry: Transform, set SRID, and convert GeoJSON
    ST_Transform(
        ST_SetSRID(
            ST_GeomFromGeoJSON(feature_object ->> 'geometry'),
            3857 -- SOURCE SRID (e.g., from your ArcGIS data)
        ),
        4326 -- TARGET SRID (e.g., standard WGS 84)
    ) AS geom

FROM
    -- Define the source data as a JSON variable (or use a parameter/bind variable in a script)
    (SELECT '
    {
      "type": "FeatureCollection",
      "features": [
        {"type": "Feature", "geometry": {"type": "Point", "coordinates": [15812247.4433, -4041116.6042]}, "properties": {"generalname": "ST MARIA GORETTI CHURCH"}},
        {"type": "Feature", "geometry": {"type": "Point", "coordinates": [15812104.6178, -4041641.6772]}, "properties": {"generalname": "DARETON POST OFFICE"}}
      ]
    }'::jsonb AS collection) AS input,
    
    -- 3. UNNEST the 'features' array into individual rows
    jsonb_array_elements(input.collection -> 'features') AS feature_object;
```

## Why GeoJSON and PostGIS Transformations?

- **Efficiency**: GeoJSON allows us to handle bulk operations directly in SQL, minimizing client-side processing.
- **Flexibility**: PostGIS functions like `ST_Transform` and `ST_GeomFromGeoJSON` handle reprojection and geometry creation efficiently.
- **Scalability**: JSONB and PostGIS enable us to process large datasets with minimal overhead.

Thank you for your time. I'm happy to answer any questions!

OR

I used WKT + client-side pyproj transform mainly because:

Simplicity: Shapely gives you WKT directly; PostGIS accepts ST_GeomFromText easily.
Deterministic: You control the PROJ version (pyproj) instead of relying on DB’s installed PROJ.
Offloads CPU: Transformation work happens in the app, not on the database.
However, WKT has downsides:

Larger payload (verbose text) vs sending raw coordinates or WKB.
PostGIS still must parse text (extra CPU).
You lose the chance to push transformation into a single, highly optimized C-level ST_Transform call inside the database.
You’re transforming then re-wrapping in ST_GeomFromText anyway.
