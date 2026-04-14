# Serverless ETL Pipeline — AWS Lambda, Glue, S3 & Snowflake

![Architecture](docs/architecture.png)

A production-ready, event-driven ELT pipeline built entirely on serverless AWS infrastructure. Raw data lands in S3, triggers Lambda for validation and routing, AWS Glue handles distributed transformation, and Snowpipe loads clean data into Snowflake — all without managing a single server.

## Architecture

```
S3 (raw)
   │
   └── S3 Event Notification
           │
           ▼
      AWS Lambda                  ← validates schema, routes by source type
           │
           ├── valid ──► AWS Glue Job       ← PySpark transformation
           │                  │
           │                  ▼
           │             S3 (processed)
           │                  │
           │                  ▼
           │            Snowpipe (auto-ingest)
           │                  │
           │                  ▼
           │            Snowflake (staging → marts)
           │
           └── invalid ► S3 (quarantine) + CloudWatch Alert
```

## Key Features

- **Event-driven** — zero polling, zero scheduled jobs. S3 upload triggers the entire pipeline automatically
- **Fully serverless** — Lambda + Glue + Snowpipe. No EC2, no clusters to manage
- **Schema validation** at ingestion boundary — bad data quarantined before it touches Snowflake
- **Idempotent** Glue jobs — safe to re-run on failure without duplicate records
- **CloudWatch** monitoring with automated alerting (MTTD < 5 minutes for failures)
- **dbt** transformation layer for business-logic SQL on top of Snowflake staging tables
- **Terraform** IaC for reproducible infrastructure deployment
- **GitHub Actions** CI/CD pipeline with automated testing

## Performance

| Metric | Value |
|---|---|
| Ingestion throughput | ~40% faster vs equivalent scheduled batch |
| Pipeline trigger latency | < 30 seconds from S3 upload to Snowflake staging |
| Mean time to detection (MTTD) | < 5 minutes via CloudWatch alerting |
| Data freshness | Hourly for dashboard consumption |

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion trigger | AWS Lambda (Python 3.11) |
| Distributed transform | AWS Glue (PySpark) |
| Raw storage | AWS S3 |
| Auto-ingest | Snowflake Snowpipe |
| Data warehouse | Snowflake |
| SQL transforms | dbt Core |
| Monitoring | AWS CloudWatch |
| IaC | Terraform |
| CI/CD | GitHub Actions |

## Project Structure

```
serverless-etl-pipeline/
├── src/
│   ├── lambda/
│   │   ├── handler.py           # Main Lambda entry point
│   │   ├── validator.py         # Schema validation logic
│   │   └── router.py            # Routes files to correct Glue job
│   ├── glue/
│   │   ├── jobs/
│   │   │   ├── sales_transform.py      # Sales data transformation
│   │   │   ├── inventory_transform.py  # Inventory data transformation
│   │   │   └── clickstream_transform.py
│   │   └── utils/
│   │       ├── spark_utils.py
│   │       └── data_quality.py
│   ├── snowflake/
│   │   ├── ddl/
│   │   │   ├── staging_tables.sql
│   │   │   └── mart_tables.sql
│   │   └── pipes/
│   │       └── snowpipe_setup.sql
│   └── dbt/
│       ├── models/
│       │   ├── staging/
│       │   └── marts/
│       ├── tests/
│       └── dbt_project.yml
├── infrastructure/
│   └── terraform/
│       ├── main.tf
│       ├── lambda.tf
│       ├── glue.tf
│       ├── s3.tf
│       ├── cloudwatch.tf
│       └── variables.tf
├── tests/
│   ├── test_lambda_handler.py
│   ├── test_validator.py
│   └── test_glue_transforms.py
├── .github/
│   └── workflows/
│       └── ci.yml
├── data/
│   └── sample/
│       ├── sales_sample.json
│       └── inventory_sample.json
├── docs/
│   └── runbook.md
├── Makefile
├── requirements.txt
└── README.md
```

## Setup & Deployment

### Prerequisites
- AWS CLI configured (`aws configure`)
- Terraform >= 1.5
- Python >= 3.11
- Snowflake account with ACCOUNTADMIN role
- dbt Core installed

### 1. Clone and install dependencies
```bash
git clone https://github.com/SRIVATSAV009/serverless-etl-pipeline
cd serverless-etl-pipeline
pip install -r requirements.txt
```

### 2. Configure environment
```bash
cp .env.example .env
# Edit .env with your AWS account ID, Snowflake credentials, etc.
```

### 3. Deploy infrastructure
```bash
cd infrastructure/terraform
terraform init
terraform plan
terraform apply
```

### 4. Deploy Lambda
```bash
make deploy-lambda
```

### 5. Set up Snowflake objects
```bash
# Run DDL scripts in order
snowsql -f src/snowflake/ddl/staging_tables.sql
snowsql -f src/snowflake/ddl/mart_tables.sql
snowsql -f src/snowflake/pipes/snowpipe_setup.sql
```

### 6. Run dbt models
```bash
cd src/dbt
dbt deps
dbt run
dbt test
```

### 7. Test end-to-end
```bash
# Upload a sample file to trigger the pipeline
aws s3 cp data/sample/sales_sample.json s3://your-bucket/raw/sales/
# Check CloudWatch logs for execution trace
```

## Running Tests
```bash
make test
# or
pytest tests/ -v --cov=src
```

## Monitoring

CloudWatch dashboard tracks:
- Lambda invocation count, errors, duration
- Glue job success/failure rate
- Snowpipe ingest lag
- Custom metric: end-to-end pipeline latency

Alerts fire to SNS (email/Slack) within 5 minutes of any failure.

## Author
Sai Srivatsav Dharini — [LinkedIn](https://linkedin.com/in/saisrivatsav) | [Portfolio](https://portfolio.com)
