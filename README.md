# FinSight: Serverless Data Ingestion & Quality Pipeline on AWS

A serverless, event-driven pipeline that validates daily transaction files from four regions (Asia, EMEA, NA, LATAM), adapts to schema changes, enforces row-level data quality, and records a complete audit trail with Slack alerts.

Built as part of the **Codebasics Virtual Internship (Data Engineering)**.

## The problem

Transaction files arrive in S3 from multiple regions. The original setup had incomplete uploads, accidental reprocessing, missing files downstream, and no visibility into what succeeded or failed.

## Architecture

```mermaid
flowchart LR
    A[Raw CSV upload<br/>S3 incoming/] --> B[AWS Lambda<br/>FinSight-Unified-Ingestion]
    B --> C{File-level<br/>validation}
    C -- fail --> Q1[quarantine/file_failed/]
    C -- pass --> D[Schema drift handling]
    D --> E[Row-level DQ]
    E -- valid rows --> P[processed/dt=.../region/]
    E -- invalid rows --> Q2[quarantine/row_rejected/]
    B --> F[(DynamoDB<br/>finsight-unified-audit)]
    F --> G[Slack alert]
    D <--> CFG[config/<br/>schema_mapping.json<br/>schema_master.json]
```

**Execution flow (strict order, one Lambda):**

| Step | What happens |
|---|---|
| A. Metadata | Parse `transactions_<region>_<YYYY-MM-DD>.csv` into region, date, file name |
| B. File validation | Must be `.csv`, non-empty, and contain a header plus at least one data row. Failures go to `quarantine/file_failed/` |
| C. Schema drift | Rename aliased headers, infer missing `region` / `transaction_date` from the file name, detect new columns and version `schema_master.json` |
| D. Row-level DQ | Validate each row; clean rows go to `processed/`, bad rows go to `quarantine/row_rejected/` with an `error_reason` column |
| E. Audit + Slack | Write one record to DynamoDB, then send a Slack message built from that stored record |

## Rules implemented

**File-level:** extension must be `.csv`; file not empty; header plus at least one data row. Failure codes: `NOT_CSV`, `EMPTY_FILE`, `HEADER_ONLY`.

**Schema drift** (events: `column_renamed`, `missing_column_inferred`, `schema_change_new_column`):
- Known aliases (for example `txn_id`, `amt`, `curr`) are renamed using `config/schema_mapping.json`.
- Only the mandatory base columns can be enriched when missing (`region` and `transaction_date` are inferred from the file name).
- Unknown columns are accepted, appended to a new version in `config/schema_master.json`, and logged.
- Concurrency-safe: the master schema is written with an S3 conditional write (`IfMatch` on the ETag). If another file updates it first, the Lambda re-reads the latest version and retries, so updates are never overwritten.

**Row-level:**
| Field | Rule |
|---|---|
| `transaction_id` | Must not be empty |
| `region` | `North America` is standardized to `NA`; must be Asia, EMEA, NA or LATAM |
| `transaction_amount` | Numeric and greater than 0 |
| `currency` | Must match region: Asia = INR, EMEA = EUR, NA = USD, LATAM = BRL |

## S3 layout

```
incoming/        raw intake (dt=YYYY-MM-DD/<region>/ recommended)
processed/       dt=YYYY-MM-DD/<region>/   clean, analytics-ready rows
quarantine/
  file_failed/   dt=YYYY-MM-DD/            files that failed file-level checks
  row_rejected/  dt=YYYY-MM-DD/            bad rows with error_reason
config/          schema_mapping.json, schema_master.json
```

Date-partition folders are created dynamically by the Lambda. Raw files that pass validation stay in `incoming/`; only failed files are moved out.

## Audit record

One DynamoDB item per file in `finsight-unified-audit` (partition key `file_name`). Fields: identity, output paths, `file_status`, `final_status`, `failed_reason`, record counts, `dq_score`, `schema_version`, `drift_events`, `processed_timestamp`. See [docs/audit_schema.md](docs/audit_schema.md).

Final statuses: `FILE_FAILED`, `PROCESSED_SUCCESS`, `PROCESSED_WITH_REJECTIONS`.

## Repository structure

```
.
├── lambda/lambda_function.py     unified ingestion Lambda (Python 3.12)
├── config/                       schema_mapping.json, schema_master.json (upload to S3 config/)
├── iam/lambda_policy.json        least-privilege inline policy template
├── sample_data/                  test files covering each scenario
├── docs/audit_schema.md          audit table field definitions
└── docs/screenshots/             add your AWS and Slack screenshots here
```

## Setup

1. **S3:** create a bucket and the folders `incoming/`, `processed/`, `quarantine/file_failed/`, `quarantine/row_rejected/`, `config/`. Upload both files from `config/` into the bucket's `config/` folder.
2. **DynamoDB:** create table `finsight-unified-audit`, partition key `file_name` (String), on-demand capacity.
3. **Slack:** create an app with an Incoming Webhook for your alerts channel and copy the webhook URL.
4. **Lambda:** create `FinSight-Unified-Ingestion` (Python 3.12, timeout 2 min, 256 MB). Paste `lambda/lambda_function.py`. Set environment variables `TABLE_NAME=finsight-unified-audit` and `SLACK_WEBHOOK_URL=<your webhook>`.
5. **IAM:** attach `iam/lambda_policy.json` to the Lambda role after replacing `<your-bucket>`, `<region>` and `<account-id>`.
6. **Trigger:** add an S3 trigger on `All object create events` with prefix `incoming/` and **no suffix** (a `.csv` suffix would stop non-CSV files from reaching the validator).

> Never commit your Slack webhook URL or AWS account details. Keep them in Lambda environment variables.

## Testing

Upload the files from `sample_data/` into `incoming/` (for example `incoming/dt=2026-12-12/asia/`):

| File | Expected outcome |
|---|---|
| `transactions_Asia_2026-12-12.csv` | `PROCESSED_WITH_REJECTIONS`: 4 valid, 6 rejected, DQ score 40 |
| `transactions_EMEA_2026-12-12.csv` (header only) | `FILE_FAILED`, `HEADER_ONLY` |
| `transactions_NA_2026-12-12.txt` | `FILE_FAILED`, `NOT_CSV` |
| `transactions_LATAM_2026-12-12.csv` (aliased headers, no region) | Processed; drift events `column_renamed`, `missing_column_inferred` |
| `transactions_NA_2026-12-13.csv` (extra `branch_id`) | Processed; `schema_change_new_column`, schema moves to the next version |

Each run should produce one audit item and one Slack message.

## Design decisions

- **One Lambda, one audit table:** replaced three separate Lambdas and three tables from earlier stages, so every file has a single traceable record.
- **Alerts come from the audit record:** the Slack message is built from the item read back from DynamoDB, so alerts always match what was stored. A Slack failure never fails the pipeline.
- **Quarantine instead of delete:** rejected data stays traceable with a reason for every row.
- **Unexpected errors** are recorded as `FILE_FAILED` with `PROCESSING_ERROR`, so no file goes silent.

## Limitations and next steps

- Idempotent retries (S3 can deliver an event more than once)
- Automated unit tests for the validation and schema functions
- Monitoring and alarms for partial failures
- Streaming or Glue/Spark for very large files (the Lambda reads the whole file into memory)

## Tech stack

AWS S3, AWS Lambda, Amazon DynamoDB, IAM, CloudWatch, Python (boto3), Slack Incoming Webhooks.

## Author

<your name> | [LinkedIn](<your-linkedin-url>)
