# Airline Analytics Platform

An end-to-end Azure data engineering project that consolidates airline booking data from on-premises files, an HTTP endpoint and Azure SQL into a Medallion data lake. The platform implements reusable ingestion pipelines, watermark-based incremental loading, Delta Lake transformations and business-ready analytical tables using Azure Data Factory.

**Implemented and validated:** 1,000 unique bookings · 0 duplicate booking IDs · 5 Silver Delta tables · 3 Gold analytical tables · Gold-to-Silver reconciliation passed.

## Solution architecture

![Solution Architecture] (architecture\airline_architecture_detailed.gif)

The platform follows a layered design in which source data is ingested into Bronze, standardized in Silver and aggregated into Gold. The orchestration pipeline runs each layer after the preceding layer succeeds. Power BI is the planned consumption layer.

## Technology stack

| Component | Technology |
| --- | --- |
| Data ingestion and orchestration | Azure Data Factory (ADF) |
| Hybrid connectivity | Self-hosted Integration Runtime |
| Relational source | Azure SQL Database |
| Lake storage | Azure Data Lake Storage Gen2 |
| Transformation | ADF Mapping Data Flows |
| Storage formats | CSV, JSON, Parquet and Delta Lake |
| Monitoring | Azure Logic Apps (notification configured) |
| Data quality validation | Python, PyArrow and delta-rs |
| Version control | Git and GitHub |
| Reporting | Power BI (planned) |

## Data sources

| Source system | Dataset | Ingestion pattern |
| --- | --- | --- |
| On-premises file system | `DimAirline.csv`, `DimFlight.csv`, `DimPassenger.csv` | Parameterized file ingestion via self-hosted IR |
| GitHub HTTP endpoint | `DimAirport.json` | HTTP ingestion of a static JSON file |
| Azure SQL Database | `FactBookings` | Incremental extraction using `booking_id` |

The datasets are synthetic and intended for development and demonstration. The source files and SQL seed scripts are included so the ingestion scenario can be recreated.

## Pipeline implementation

### End-to-end orchestration

The `end_to_end_pipeline` invokes the ingestion, Silver and Gold pipelines in sequence. Within `master_ingestion`, independent file, HTTP and SQL ingestion activities run in parallel, with the transformation stages following successful ingestion.

| Pipeline | Responsibility |
| --- | --- |
| `end_to_end_pipeline` | Coordinate Bronze, Silver and Gold processing |
| `master_ingestion` | Coordinate the three source ingestion pipelines |
| `on_prem_dynamic_ingestion` | Reusable, parameterized file ingestion |
| `api_ingestion` | Retrieve the airport JSON over HTTP |
| `sql_ingestion` | Extract new bookings and maintain the watermark |
| `silver_ingestion` | Execute the Silver transformation data flow |
| `gold_ingestion` | Execute the Gold aggregation data flow |

![End-to-end pipeline orchestration](docs/screenshots/end_to_end_pipeline.png)

[View master ingestion pipeline](docs/screenshots/master_ingestion.png)

### Dynamic file ingestion

The on-premises ingestion pipeline uses dataset and pipeline parameters, a ForEach activity and dynamic file paths to process multiple input files through a reusable Copy Data activity. Parameters are supplied by the parent pipeline, and a dynamic `TabularTranslator` mapping supports configurable column mappings.

The self-hosted Integration Runtime bridges the local Windows file system and Azure Data Factory.

[View parameterized ForEach implementation](docs/screenshots/onPrem_dynamic_ingestion.png)

### Watermark-based incremental SQL ingestion

The SQL pipeline maintains the last successfully ingested booking ID in a watermark JSON file. Each execution reads the previous watermark, determines the current upper bound and extracts records within that range. The watermark is advanced after a successful copy.

The extraction condition is logically equivalent to:

```sql
WHERE booking_id > @previous_watermark
  AND booking_id <= @current_watermark
```

| Load | Previous watermark | Current watermark | Records added |
| --- | ---: | ---: | ---: |
| Initial | 0 | 899 | 899 |
| Incremental | 899 | 1000 | 101 |
| **Total** | | | **1,000** |

![Incremental SQL ingestion and watermark logic](docs/screenshots/incremental_ingestion.png)

## Medallion architecture

| Layer | Storage format | Role |
| --- | --- | --- |
| Bronze | CSV, JSON, Parquet | Preserve ingested source data |
| Silver | Delta Lake | Clean, standardize and consolidate source data |
| Gold | Delta Lake | Serve analytical aggregates |

### Bronze: raw ingestion

The Bronze layer retains the files received from the on-premises and HTTP sources and the Parquet output from Azure SQL. The exported SQL files were validated together to contain 1,000 unique booking IDs with no duplicates.

### Silver: standardized data

Five Delta tables are produced through ADF Mapping Data Flows. Transformations include data type conversion, string normalization, derived demographic attributes, booking validity filters and key-based upserts.

| Silver dataset (folder) | Validated rows | Purpose |
| --- | ---: | --- |
| `DimAirline` | 10 | Airline attributes |
| `DimAiport` | 10 | Airport attributes (folder name as implemented) |
| `DimFlight` | 100 | Flight attributes |
| `DimPassenger` | 100 | Passenger attributes and age groups |
| `DimBookings` | 1,000 | Cleaned booking-level facts |

[View Silver transformation data flow](docs/screenshots/silver_dataflow.png)

### Gold: analytical data products

The Gold layer uses joins to enrich bookings with dimensional attributes, then calculates grouped booking volumes, ticket values and related metrics.

| Analytical table | Grain | Metrics | Validated rows |
| --- | --- | --- | ---: |
| `AirlinePerformance` | Airline | Total bookings, total ticket value, average ticket price, average flight duration, revenue rank | 10 |
| `RoutePerformance` | Directional origin–destination route | Total bookings, total ticket value, average ticket price, average flight duration | 90 |
| `PassengerAnalysis` | Age group × gender × country | Total bookings, distinct passengers within each segment, total ticket value, average ticket price | 60 |

Origin and destination airports are joined separately to the airport dimension so that route direction is preserved. The `total_revenue` metric represents the sum of synthetic ticket costs, not verified accounting revenue.

[View Gold aggregation and join data flow](docs/screenshots/gold_dataflow.png)

## Data quality and reconciliation

The repository includes actual exported pipeline outputs and a Python validation script. Delta tables are read using their transaction logs instead of concatenating physical Parquet files from multiple table versions.

| Check | Observed result |
| --- | --- |
| Bronze bookings | 1,000 records, 1,000 unique IDs |
| Silver bookings | 1,000 records, 1,000 unique IDs |
| Duplicate booking IDs in Bronze and Silver | 0 |
| AirlinePerformance | 10 rows; booking count and total ticket value reconcile to Silver |
| RoutePerformance | 90 rows; booking count and total ticket value reconcile to Silver |
| PassengerAnalysis | 60 rows; booking count and total ticket value reconcile to Silver |

All three Gold reconciliations passed. Each table independently represents the same booking population, so totals must **not** be added across Gold tables.

Run the [validation script](tests/validate_medallion.py) against the included data to reproduce these checks.

## Repository structure

```text
azure-airline-data-platform/
├── architecture/          # Solution architecture
├── adf/                   # Sanitized Azure Data Factory resources
│   ├── factory/
│   ├── pipeline/
│   ├── dataflow/
│   ├── dataset/
│   ├── linkedService/
│   └── integrationRuntime/
├── data/
│   ├── source/            # Original synthetic source files
│   ├── bronze/            # Actual raw ingestion outputs
│   ├── silver/            # Delta tables and transaction logs
│   └── gold/              # Analytical Delta tables and logs
├── sql/                   # Initial and incremental SQL load scripts
├── tests/                 # Data verification and reconciliation
├── docs/screenshots/      # ADF implementation evidence
├── monitoring/            # Monitoring artifacts (reserved)
├── powerbi/               # Reporting artifacts (planned)
├── requirements.txt
└── README.md
```

## Reproduce the project

### Validate the exported data locally

No Azure subscription or credentials are required to run the local reconciliation tests.

```powershell
git clone https://github.com/ASH-030/azure-airline-data-platform.git
cd azure-airline-data-platform

python -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python tests/validate_medallion.py
```

### Recreate the Azure pipeline

1. Provision Azure Data Factory, Azure SQL Database and a storage account with ADLS Gen2 support. Create the Bronze, Silver, Gold and watermark storage locations.
2. Install and register a self-hosted Integration Runtime on a Windows machine. Place the three on-premises CSV files in the configured source directory and make them accessible to the runtime.
3. Run [the initial SQL load](sql/01_initial_bookings.sql) to create and seed the bookings table with IDs 1–899.
4. Recreate the Azure Data Factory objects using the resource definitions in [`adf/`](adf/). Replace placeholders with your own linked service connections, authentication, paths and Logic App configuration. Initialize the previous watermark to 0.
5. Execute the end-to-end pipeline. Confirm the initial watermark reaches 899. Run [the incremental SQL load](sql/02_incremental_bookings.sql), then execute the pipeline again and confirm the watermark reaches 1000.
6. Verify the Silver and Gold outputs. Export the table directories with their transaction logs intact before running the local validation again against those outputs.

The ADF definitions are sanitized reference resources, not a turnkey deployment package. Credentials and environment-specific connection values must be configured separately; do not commit them.

## Version control and monitoring

ADF authoring resources are versioned with Git. The public repository contains a sanitized copy of the implementation, exported data and reproducible validation checks. Feature branches and pull requests were used to integrate project components.

A Logic App failure notification was configured for SQL ingestion. End-to-end alert delivery and failure propagation still require a dedicated failure test.

## Current scope and limitations

- The data is synthetic. Flight IDs and airline associations do not consistently represent real-world flight operations, so the results demonstrate pipeline correctness rather than actual airline performance.
- The incremental mechanism uses monotonically increasing booking IDs and is designed for inserts. Changes to existing bookings, deletions and late-arriving changes are outside its current scope.
- The local validation confirms the included snapshots and aggregate reconciliation. It does not establish production SLA, load capacity or complete operational resilience. A controlled no-new-data rerun and a simulated ingestion failure remain to be tested.

