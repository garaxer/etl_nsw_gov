# NSW Geospatial ETL Pipeline

A modern TypeScript ETL (Extract, Transform, Load) pipeline for processing NSW Features of Interest geospatial data from ESRI services into PostgreSQL/PostGIS with GDA2020 coordinate transformation.

## Features

- **Streaming Architecture**: Memory-efficient processing of large datasets
- **Coordinate Transformation**: WGS84 to GDA2020 (EPSG:7844) conversion using proj4
- **GeoJSON Output**: Modern geometry format for better interoperability
- **REST API**: Monitor pipeline status and query data
- **Type Safety**: Full TypeScript implementation with Zod validation
- **Comprehensive Testing**: Unit and integration tests with Jest
- **Modern Tooling**: ESLint with FP rules, dotenv configuration

## Quick Start

### Prerequisites

- Node.js 20+ 
- PostgreSQL 12+ with PostGIS extension
- npm

### Installation

```bash
# Clone and install dependencies
git clone <repository-url>
cd nsw-geospatial-etl
npm install

# Copy environment configuration
cp .env.example .env
# Edit .env with your database credentials

# Build the project
npm run build
```

### Database Setup

```sql
-- Create database and enable PostGIS
CREATE DATABASE geospatial_etl;
\c geospatial_etl;
CREATE EXTENSION postgis;
```

### Running the ETL Pipeline

```bash
# Run the complete ETL pipeline
npm run etl

# Or start the API server
npm run api

# Development mode with hot reload
npm run dev
```

## API Endpoints

### Health & Status
- `GET /health` - Service health check
- `GET /api/pipeline/status` - Pipeline execution status
- `POST /api/pipeline/start` - Start ETL pipeline

### Data & Testing
- `GET /api/data/count` - Get feature count in database
- `GET /api/test/connectivity` - Test ESRI service connectivity
- `GET /api/sample/queries?limit=10` - Sample data and query examples

## Example Usage

### ESRI Service Queries

The URL builder supports various query patterns:

```typescript
import { ESRIUrlBuilder } from './src/utils/url-builder';

const builder = new ESRIUrlBuilder('https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3');

// Basic query with pagination
const url = builder.buildQueryUrl({
  resultOffset: 2,
  resultRecordCount: 2,
  outSR: '4326',
  returnGeometry: true
});
// Returns: .../query?where=1%3D1&f=json&returnGeometry=true&resultOffset=2&resultRecordCount=2&outSR=4326

// Count query
const countUrl = builder.buildCountUrl();
// Returns: .../query?where=1%3D1&f=json&returnCountOnly=true

// Service information
const infoUrl = builder.buildServiceInfoUrl();
// Returns: ...?f=json
```

### cURL Examples

```bash
# Get service information
curl "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3?f=json"

# Query features with geometry in WGS84
curl "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&f=json&resultRecordCount=2&outSR=4326&returnGeometry=true"

# Query features without geometry
curl "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&f=json&resultRecordCount=2&returnGeometry=false"

# Get feature count
curl "https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3/query?where=1%3D1&f=json&returnCountOnly=true"
```

### PostGIS Query Examples

Once data is loaded, you can query it using PostGIS functions:

```sql
-- Get features by category
SELECT * FROM nsw_features_of_interest 
WHERE attributes->>'category' = 'Religious';

-- Find features within a bounding box (Sydney area)
SELECT 
  attributes->>'generalname' as name,
  ST_AsText(geometry) as location
FROM nsw_features_of_interest 
WHERE ST_Within(
  geometry, 
  ST_MakeEnvelope(150.5, -34.0, 151.5, -33.0, 4326)
);

-- Features within 1km of Sydney Opera House
SELECT 
  attributes->>'generalname' as name,
  ST_Distance(geometry, ST_Point(151.2153, -33.8568)::geography) as distance_m
FROM nsw_features_of_interest 
WHERE ST_DWithin(
  geometry, 
  ST_Point(151.2153, -33.8568)::geography, 
  1000
) 
ORDER BY distance_m;

-- Count features by category
SELECT 
  attributes->>'category' as category, 
  COUNT(*) as count
FROM nsw_features_of_interest 
GROUP BY attributes->>'category' 
ORDER BY COUNT(*) DESC;

-- Export as GeoJSON FeatureCollection
SELECT jsonb_build_object(
  'type', 'FeatureCollection',
  'features', jsonb_agg(
    jsonb_build_object(
      'type', 'Feature',
      'geometry', ST_AsGeoJSON(geometry)::jsonb,
      'properties', attributes
    )
  )
) FROM nsw_features_of_interest LIMIT 100;
```

## Configuration

Environment variables (see `.env.example`):

```bash
# Database Configuration
DB_HOST=localhost
DB_PORT=5432
DB_NAME=geospatial_etl
DB_USER=postgres
DB_PASSWORD=your_password
DB_SSL=false

# ESRI Service Configuration
ESRI_SERVICE_URL=https://portal.spatial.nsw.gov.au/server/rest/services/NSW_Features_of_Interest_Category/FeatureServer/3
BATCH_SIZE=1000         # Default: BATCH.DEFAULT_SIZE (1000)
MAX_RETRIES=3           # Default: RETRY.MAX_ATTEMPTS (3)
RETRY_DELAY=1000        # Default: RETRY.DEFAULT_DELAY (1000ms)

# Coordinate Reference Systems (uses CRS constants)
SOURCE_CRS=EPSG:4326    # Default: CRS.WGS84
TARGET_CRS=EPSG:7844    # Default: CRS.GDA2020

# Application
PORT=3000
LOG_LEVEL=info
NODE_ENV=development
```

**Constants Usage**: The application uses centralized constants from `src/constants/index.ts` for:
- **CRS values**: `CRS.WGS84`, `CRS.GDA2020`, `CRS.WEB_MERCATOR`
- **ESRI WKID values**: `ESRI_WKID.WGS84`, `ESRI_WKID.GDA2020`, etc.
- **Batch sizes**: `BATCH.DEFAULT_SIZE`, `BATCH.MAX_SIZE`
- **Retry configuration**: `RETRY.MAX_ATTEMPTS`, `RETRY.DEFAULT_DELAY`

This ensures consistency across the extractor, transformer, tests, and configuration.

## Data Flow

1. **Extract**: Stream data from ESRI FeatureServer with pagination
2. **Transform**: 
   - Convert ESRI Point geometry to GeoJSON format
   - Reproject coordinates from WGS84 to GDA2020
   - Sanitize and normalize attributes
   - Add metadata (timestamps, source info)
3. **Load**: Batch insert into PostgreSQL/PostGIS with spatial indexing

## Architecture

```
┌─────────────┐    ┌──────────────┐    ┌─────────────┐
│ ESRI        │    │ Geospatial   │    │ PostgreSQL  │
│ Extractor   ├───►│ Transformer  ├───►│ Loader      │
│ (Streaming) │    │ (GeoJSON)    │    │ (PostGIS)   │
└─────────────┘    └──────────────┘    └─────────────┘
       │                   │                   │
       ▼                   ▼                   ▼
   Pagination         Coordinate         Spatial
   Retry Logic        Transformation     Indexing
   Rate Limiting      Attribute          Batch Insert
                      Sanitization
```

## Development

```bash
# Run tests
npm test
npm run test:watch
npm run test:coverage

# Linting
npm run lint
npm run lint:fix

# Type checking
npm run build
```

## Database Schema

```sql
CREATE TABLE nsw_features_of_interest (
  id SERIAL PRIMARY KEY,
  geometry GEOMETRY(POINT, 4326),
  source_url TEXT NOT NULL,
  ingestion_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
  original_crs TEXT NOT NULL,
  transformed_crs TEXT,
  attributes JSONB NOT NULL
);

-- Spatial index for geometry queries
CREATE INDEX idx_nsw_features_of_interest_geometry 
ON nsw_features_of_interest USING GIST (geometry);

-- JSON index for attribute queries
CREATE INDEX idx_nsw_features_of_interest_attributes 
ON nsw_features_of_interest USING GIN (attributes);
```

## Error Handling

- **Network errors**: Automatic retry with exponential backoff
- **Coordinate transformation errors**: Fallback to original coordinates with warning
- **Database errors**: Transaction rollback and detailed logging
- **Memory management**: Streaming processing prevents OOM errors

## Performance

- **Batch processing**: 100-1000 records per database transaction
- **Memory efficient**: Streaming architecture with object mode
- **Spatial indexing**: GIST index for fast geometry queries
- **JSON indexing**: GIN index for attribute queries

## Contributing

1. Follow TypeScript best practices
2. Add tests for new features
3. Update documentation
4. Run linting and type checking

## License

MIT License - see LICENSE file for details.