# NSW Geospatial ETL Pipeline

Python-based ETL pipeline that extracts geospatial data from NSW ESRI Feature Service, transforms coordinates, and loads into PostgreSQL/PostGIS database.

## Features
- **Coordinate Transformation**: Converts from Web Mercator (EPSG:3857) to GDA2020 (EPSG:7844)
- **Streaming ETL**: Processes data in batches for memory efficiency
- **Complete Schema Extraction**: Captures all 27 fields from the source API
- **Data Validation**: Built-in validation and error handling
- **Production Ready**: Comprehensive logging and monitoring

## Prerequisites

- Python 3.13+
- PostgreSQL with PostGIS extension
- `uv` package manager (recommended) https://docs.astral.sh/uv/getting-started/installation/

## Setup instructions

### 1. Configure Database
Add DB_PASSWORD and DB_HOST to your environment or update the file manually

### 2. Run ETL Pipeline
```bash
uv run main.py
```

### 3. Install Dependencies
```bash
uv sync --dev  # Installs all dependencies including pytest
```

### 4. Run Tests
```bash
uv run python -m pytest test_nsw_geospatial_etl.py -v
```

# Assumptions
1. Bulk first load used (E → T → L) because dataset fits easily in memory. Streaming mode flag added for larger layers to keep memory bounded and enable earlier validation.

2. A query param outSR=7844 was intentionally not used so the pipeline demonstrates a transformation step. You can validate a specific record with:

   Source sample (outSR=7844):
   https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&f=json&resultRecordCount=1&returnGeometry=true&resultOffset=2&outFields=*&outSR=7844

   Example DB check:
   SELECT * FROM nsw_features WHERE objectid = 653;

3. For extremely large future layers a DataFrame / Spark (PySpark) approach or AWS Glue job could be substituted; current scale does not require distributed compute.

4. To host it in Glue a lightweight wrapper starts a SparkSession (see glue.py).

5. Design Choices. 
PyProj vs ST_Transform:
While I found it to be quicker using ST_Transform, using pyproj showcases a transform step and minimizes expensive db math and provides stab reproducibility. On the down side we would have two steps to retry if it fails and the proj version is no longer centralised in the database.

execute_batch vs execute_values:
execute_batch would be safer, but I assume the datatypes are correct from source, we could implement a 'continue where we left off'.
execute_values is faster, would have to retry the whole thing

Geojson vs well-known-text:
More readable, easier database queries, don't have to do inserts like this ` (feature_object -> 'properties' ->> 'generalname') AS generalname,`
(see detailed table below).

## Design Choices (Trade‑offs)
| Aspect | Option A | Option B | Chosen (Current) | When to Prefer Other |
|--------|----------|----------|------------------|----------------------|
| CRS Transform | Client (pyproj) | In DB (ST_Transform) | In DB (main branch now uses raw x,y to DB) | Use client if DB CPU constrained or need exact frozen PROJ version outside DB |
| Geometry Format | WKT | Raw coords + ST_MakePoint | Raw coords | WKT fine for quick scripts or when already producing Shapely objects |
| Geometry Packaging | Individual fields | GeoJSON / JSONB | Raw coords | GeoJSON if you need JSONB indexing or multi-geometry types |
| Insert Method | execute_batch | execute_values | execute_values | execute_batch when partial failure isolation needed |
| Mode | Bulk (all then load) | Streaming (chunked) | Bulk by default | Streaming for memory pressure / early validation |

## Environment Variables
| Name | Description | Default | Example Override |
|------|-------------|---------|------------------|
| SOURCE_URL | ESRI layer base URL | NSW Features layer | custom URL for other layer |
| REQUESTED_CRS | CRS requested from API | EPSG:3857 | EPSG:4326 |
| TARGET_CRS | Output CRS in DB | EPSG:7844 | EPSG:4326 |
| EXTRACT_BATCH_SIZE | Records per API request | 1000 | 5000 |
| LOAD_BATCH_SIZE | Rows per DB batch insert | 1000 | 20000 |
| MAX_RETRIES | API retry attempts | 3 | 5 |


## Architecture

```
NSW ESRI API → Extract → Transform → PostgreSQL/PostGIS
              (HTTP)    (CRS)      (Batch Insert)
```
### Tooling

This ETL pipeline leverages a combination of industry-standard tools and libraries to ensure robustness and scalability:
- **Python**: The core programming language for the ETL pipeline, chosen for its rich ecosystem and ease of use.
- **PostgreSQL/PostGIS**: A powerful relational database with spatial capabilities, used for storing and querying geospatial data.
- **psycopg2**: A PostgreSQL adapter for Python, enabling efficient database interactions.
- **pyproj**: A library for coordinate system transformations, ensuring accurate reprojection of geometries.
- **shapely**: A library for geometry processing, used to handle and validate spatial data.
- **requests**: A simple HTTP library for interacting with the NSW ESRI Feature Service API.
- **pytest**: A testing framework for ensuring code quality and reliability.
- **uv**: A modern Python package manager for dependency management and task automation.

### Target Schema
```sql
CREATE TABLE nsw_features (
    id SERIAL PRIMARY KEY,
    objectid INTEGER,
    generalname TEXT,
    urbanity VARCHAR(10),
    geometry GEOMETRY(GEOMETRY, 7844),
    source_url TEXT,
    ingestion_timestamp TIMESTAMP WITH TIME ZONE,
    -- ... 20+ additional fields
);
```

## Testing

```bash
# All tests
uv run python -m pytest -v

# Skip integration tests (default)
uv run python -m pytest -m "not integration" -v

# Run integration tests (requires DB/API)
uv run python -m pytest -m integration -v
```

## File Structure

```
python/
├── main.py                     # Main ETL pipeline
├── test_nsw_geospatial_etl.py  # Test suite
├── pyproject.toml              # Dependencies
└── README.md                   # This file
```

## Dependencies

### Core Libraries
- `psycopg2`: PostgreSQL connectivity
- `pyproj`: Coordinate system transformations
- `shapely`: Geometry processing
- `requests`: HTTP API calls

### Development
- `pytest`: Testing framework

### Common Issues

**Database Connection**:
```bash
# Check PostgreSQL is running
pg_ctl status

# Verify PostGIS extension
psql -c "SELECT PostGIS_Version();"
```

**API Connectivity**:
```bash
# Test API endpoint
curl "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1=1&returnCountOnly=true&f=json"
```

# Sample queries
```SQL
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
```

### Examples

Here are some examples of how to use the ETL pipeline with the argparse-based CLI:

#### Run in Bulk Mode
```bash
uv run main.py --target-crs EPSG:7844 --requested-crs EPSG:3857 --extract-batch-size 1000 --load-batch-size 500
```

#### Run in Streaming Mode
```bash
uv run main.py --stream --extract-batch-size 500 --load-batch-size 250
```

#### Override CRS
```bash
uv run main.py --target-crs EPSG:4326 --requested-crs EPSG:3857
```

These examples demonstrate the flexibility of the CLI for different use cases.