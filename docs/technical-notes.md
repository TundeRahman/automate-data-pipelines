# Automate Data Pipelines with Apache Airflow

A Udacity Data Engineering project that builds automated, monitored, and reusable data pipelines using Apache Airflow to load and transform data in Amazon Redshift.

## Project Overview

This project implements an ETL pipeline for a music streaming company (Sparkify) that ingests JSON log and song data from Amazon S3 into a Redshift data warehouse using custom Airflow operators.

## Pipeline Architecture

```
Begin_execution
    |
    +---> Stage_events --+
    |                    +--> Load_songplays_fact_table
    +---> Stage_songs ---+
                              |
              +---------------+---------------+--------+
              |               |               |        |
        Load_users    Load_songs    Load_artists    Load_time
              |               |               |        |
              +---------------+---------------+--------+
                              |
                    Run_data_quality_checks
                              |
                        End_execution
```

## Tech Stack

- **Apache Airflow 2.6.0** - workflow orchestration
- **Amazon Redshift Serverless** - cloud data warehouse
- **Amazon S3** - raw data storage (JSON log and song files)
- **Docker / Docker Compose** - local Airflow environment
- **Python 3**

## Project Structure

```
.
├── dags/
│   ├── final_project.py        # Main DAG definition
│   └── default-args.py         # Default arguments reference
├── plugins/
│   ├── operators/
│   │   ├── stage_redshift.py   # Stages JSON data from S3 to Redshift
│   │   ├── load_fact.py        # Loads the songplays fact table
│   │   ├── load_dimension.py   # Loads dimension tables (users, songs, artists, time)
│   │   └── data_quality.py     # Runs data quality checks
│   └── helpers/
│       └── sql_queries.py      # SQL INSERT queries for each table
├── create_table.py             # Script to create Redshift tables
├── sql_queries.py              # Additional SQL queries
├── dwh.cfg                     # Redshift cluster configuration
├── Dockerfile                  # Custom Airflow image
└── docker-compose.yaml         # Airflow services (webserver, scheduler, worker, etc.)
```

## Custom Operators

| Operator | Description |
|---|---|
| `StageToRedshiftOperator` | Copies JSON data from S3 to Redshift staging tables using `COPY` with IAM Role or temp credentials |
| `LoadFactOperator` | Inserts data into the `songplays` fact table with optional truncate-insert mode |
| `LoadDimensionOperator` | Inserts data into dimension tables (`users`, `songs`, `artists`, `time`) with append or truncate-insert mode |
| `DataQualityOperator` | Validates that tables are non-empty and checks for NULL values in key columns |

## Data Model

The pipeline populates a star schema in Redshift:

- **Fact table:** `songplays`
- **Dimension tables:** `users`, `songs`, `artists`, `time`
- **Staging tables:** `staging_events`, `staging_songs`

## Getting Started

### Prerequisites

- Docker and Docker Compose
- AWS account with Redshift and S3 access
- An IAM role with S3 read permissions attached to your Redshift cluster

### Setup

1. Clone the repo:
   ```bash
   git clone https://github.com/TundeRahman/automate-data-pipelines.git
   cd automate-data-pipelines
   ```

2. Configure `dwh.cfg` with your Redshift cluster details:
   ```ini
   [CLUSTER]
   HOST=<your-redshift-endpoint>
   DWH_DB=<database-name>
   DWH_DB_USER=<username>
   DWH_DB_PASSWORD=<password>
   DWH_PORT=5439

   [IAM_ROLE]
   IAM_ROLE=<your-iam-role-arn>
   ```

3. Start Airflow:
   ```bash
   docker-compose up
   ```

4. Open the Airflow UI at `http://localhost:8080` (default credentials: `airflow` / `airflow`).

5. Configure Airflow connections:
   - `redshift` - PostgreSQL connection to your Redshift cluster
   - `aws_credentials` - AWS connection with your access key and secret

   Then add an Airflow variable (Admin > Variables):
   - `redshift_iam_role_arn` - ARN of the IAM role Redshift uses to read from S3

6. Create Redshift tables:
   ```bash
   python create_table.py
   ```

7. Enable and trigger the `final_project` DAG in the Airflow UI.

## DAG Schedule

The pipeline runs **hourly** (`0 * * * *`), reloading the staging tables and rebuilding the fact and dimension tables on each run.
