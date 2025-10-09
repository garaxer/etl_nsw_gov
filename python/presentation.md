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
- `--use-concurrency`: Enable concurrent extraction.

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