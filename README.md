# Hadoop-Based CDR Batch Analytics Pipeline

This project implements a production-style batch analytics pipeline for processing telecommunications Call Detail Records (CDRs). It leverages the Hadoop ecosystem (HDFS), Apache Spark for distributed computation, and Apache Airflow for orchestration.

## Architecture Overview

- **Storage Layer**: HDFS (NameNode & DataNode) provides fault-tolerant distributed storage.
- **Compute Layer**: Apache Spark (Master & Worker) handles high-performance data processing.
- **Orchestration Layer**: Apache Airflow schedules and triggers Spark jobs via DAGs.
- **Data Generation**: A custom Python-based generator produces 2 million+ records with simulated data skew (Whale Callers).

## Project Structure

```text
project-root/
├── docker-compose.yml       # Infrastructure orchestration
├── run_pipeline.sh          # Unified query transformation script
├── Dockerfile.data          # Data generator build file
├── .env.example            # Environment templates
├── data/
│   ├── generate_records.sh  # Generation wrapper
│   └── generate_records.py  # Skewed data generation logic
├── jobs/
│   ├── top_callers.py       # Query 1: Top 100 callers by spend
│   ├── tower_heatmap.py     # Query 2: Tower utilization heatmap
│   ├── anomalous_calls.py   # Query 3: Anomalous call detection (3σ)
│   ├── revenue_recon.py     # Query 4: Total revenue reconciliation
│   └── utils.py             # Shared manifest generation logic
├── dags/
│   ├── top_callers_dag.py
│   ├── tower_heatmap_dag.py
│   ├── anomalous_calls_dag.py
│   └── revenue_recon_dag.py
└── output/                  # Job outputs and _MANIFEST.json files
```

## Setup Instructions

### Prerequisites
- Docker & Docker Compose
- Minimum 8GB RAM allocated to Docker Engine

### 1. Initialize the environment
```bash
# Set up environment variables
cp .env.example .env

# Build and start services
docker-compose up --build -d
```

### 2. Wait for Health Checks
Wait until all services are healthy. You can check the status with:
```bash
docker ps
```
The `airflow` container depends on `data-generator`, meaning the 2 million records will be generated automatically before Airflow starts.

## Running the Pipeline

Use the `run_pipeline.sh` script to trigger specific analytics jobs.

| Logical Query | Command | Description |
|---|---|---|
| Top Callers | `./run_pipeline.sh top_callers` | Identifies top 100 spenders. |
| Tower Heatmap | `./run_pipeline.sh tower_heatmap` | Calculates calls per tower per hour. |
| Anomalous Calls | `./run_pipeline.sh anomalous_calls` | Detects calls > 3σ from user mean. |
| Revenue Recon | `./run_pipeline.sh revenue_recon` | Sums all charge amounts. |

### Output Verification
Outputs are saved to the `output/` directory on the host:
- Results: `output/{job_name}/{run_id}/*.csv`
- Manifest: `output/{job_name}/{run_id}/_MANIFEST.json`

## Advanced Features

### Data Skew & Custom Partitioning
The `anomalous_calls.py` job implements custom partitioning by repartitioning the dataset by `caller_id`. This ensures that all records for a specific user are collocated on the same executor, allowing for efficient stateful calculation of the mean and standard deviation via Spark Window functions. This approach handles the "Whale Caller" data skew by optimizing the parallel processing of user groups.

### Manifest Reporting
Every job produces a standardized `_MANIFEST.json` containing:
- Job metadata (name, run ID, timestamp)
- Input/Output paths
- Record counts
- Execution status
