# NSW Geospatial ETL Pipeline

Python-based ETL pipeline that extracts geospatial data from NSW ESRI Feature Service, transforms coordinates, and loads into PostgreSQL/PostGIS database.

## Features
- **Coordinate Transformation**: Converts from Web Mercator (EPSG:3857) to GDA2020 (EPSG:7844)
- **Streaming ETL**: Processes data in batches for memory efficiency
- **Complete Schema Extraction**: Captures all 27 fields from the source API
- **Data Validation**: Built-in validation and error handling
- **Production Ready**: Comprehensive logging and monitoring

## Architecture

```
NSW ESRI API → Extract → Transform → PostgreSQL/PostGIS
              (HTTP)    (CRS)      (Batch Insert)
```

## Prerequisites

- Python 3.13+
- PostgreSQL with PostGIS extension
- `uv` package manager (recommended)

## Quick Start

### 1. Install Dependencies
```bash
uv sync --dev  # Installs all dependencies including pytest
```

### 2. Configure Database
Create `local_config.py`:
```python
LOCAL_CONFIG = {
    "database": {
        "host": "localhost",
        "port": 5432,
        "database": "nsw_geospatial",
        "username": "postgres",
        "password": "your_password"
    }
}
```

### 3. Run ETL Pipeline
```bash
uv run python main.py
```

### 4. Run Tests
```bash
uv run python -m pytest test_nsw_geospatial_etl.py -v
```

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

### Processing Settings
```python
CONFIG = {
    "BATCH_SIZE": 1000,        # Records per batch
    "MAX_RETRIES": 3,          # API retry attempts
    "CHECKPOINT_INTERVAL": 10, # Logging frequency
}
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
├── local_config.py             # Local development config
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


