# AWS Serverless Event-Driven ETL Pipeline

> **Project:** Automated CSV/JSON ingestion, validation, transformation and Parquet delivery on AWS  
> **Services in scope:** Amazon S3, Amazon EventBridge, AWS Lambda, AWS Glue, Amazon SNS, Amazon CloudWatch and AWS IAM  
> **Automation goal:** Uploading a supported file to the S3 `input/` prefix starts the ETL pipeline automatically. Success and failure are reported by email.

---

## Table of contents

1. [Project overview](#1-project-overview)
2. [Business problem and objectives](#2-business-problem-and-objectives)
3. [Architecture diagram](#3-architecture-diagram)
4. [End-to-end flow diagram](#4-end-to-end-flow-diagram)
5. [AWS services and responsibilities](#5-aws-services-and-responsibilities)
6. [Repository structure](#6-repository-structure)
7. [Resource naming and prerequisites](#7-resource-naming-and-prerequisites)
8. [S3 bucket and folder layout](#8-s3-bucket-and-folder-layout)
9. [IAM roles and permissions](#9-iam-roles-and-permissions)
10. [SNS email notification setup](#10-sns-email-notification-setup)
11. [AWS Glue ETL implementation](#11-aws-glue-etl-implementation)
12. [Lambda and Boto3 trigger implementation](#12-lambda-and-boto3-trigger-implementation)
13. [EventBridge configuration](#13-eventbridge-configuration)
14. [Success and failure email behavior](#14-success-and-failure-email-behavior)
15. [CloudWatch logging and monitoring](#15-cloudwatch-logging-and-monitoring)
16. [Retries, exception handling and idempotency](#16-retries-exception-handling-and-idempotency)
17. [Sample input and expected outputs](#17-sample-input-and-expected-outputs)
18. [Deployment guide](#18-deployment-guide)
19. [Test plan and demonstration](#19-test-plan-and-demonstration)
20. [Troubleshooting](#20-troubleshooting)
21. [Cost estimation](#21-cost-estimation)
22. [Security and operational recommendations](#22-security-and-operational-recommendations)
23. [Cleanup procedure](#23-cleanup-procedure)
24. [Project completion checklist](#24-project-completion-checklist)

---

## 1. Project overview

This project implements a serverless, event-driven Extract, Transform and Load (ETL) pipeline. A user or upstream system uploads a CSV or JSON file to Amazon S3. Amazon EventBridge detects the S3 object-created event and invokes AWS Lambda. Lambda validates the event and starts an AWS Glue job using Python and Boto3.

Glue reads the input, validates the schema and records, cleans fields, separates invalid rows, removes duplicate employee IDs, applies transformations and writes Parquet output to distinct S3 prefixes. Glue job state events are routed through EventBridge to Amazon SNS. A confirmed SNS email subscription receives a success notification when Glue succeeds and a failure notification when the job fails, times out or is stopped. Lambda also publishes a trigger-failure notification if it cannot start the Glue job.

CloudWatch collects logs and metrics to support monitoring and troubleshooting.

### Project goals

- Detect CSV and JSON uploads automatically.
- Start Glue ETL through Lambda and Boto3.
- Validate file readability, required columns and record values.
- Clean, transform and deduplicate records.
- Store valid and rejected data separately.
- Convert outputs to Parquet.
- Send success and failure emails.
- Log failures and pipeline activity.
- Configure retry behavior and duplicate event protection.
- Use IAM roles and least-privilege policies.
- Provide a reproducible deployment, testing and cleanup guide.

## 2. Business problem and objectives

### Existing problem

Manual data processing can cause:
- Missed or delayed file processing.
- Inconsistent validation and transformations.
- Duplicate records.
- Unclear failure ownership and delayed notification.
- Manual effort to run jobs and check output.
- Poor traceability of job runs and input files.

### Proposed solution

The pipeline reacts to S3 events and runs only when files arrive. AWS-managed services handle event routing, compute, ETL, notification and monitoring. Output paths are separated by processing run so one input does not overwrite another run's results.

## 3. Architecture diagram

```mermaid
flowchart LR
    U[Developer or Data Producer] -->|Upload CSV or JSON| S3I[(S3 Input Bucket)]
    S3I -->|Object Created event| EB1[EventBridge S3 Rule]
    EB1 -->|Invoke| L1[AWS Lambda]
    L1 -->|StartJobRun| G[AWS Glue ETL Job]
    G -->|Schema and data validation| G
    G -->|Valid records| S3P[(S3 Processed Output)]
    G -->|Rejected records| S3R[(S3 Rejected Output)]
    G -->|Job state event| EB2[EventBridge Glue State Rules]
    EB2 -->|Notify| SNS[Amazon SNS]
    SNS -->|Email| User[Subscriber]

    L1 --> CW[Amazon CloudWatch Logs]
    G --> CW
    IAM[AWS IAM] -.->|Scoped permissions| L1
    IAM -.->|Job permissions| G
    IAM -.->|Event permissions| EB1
    IAM -.->|Event permissions| EB2
    IAM -.->|Publish permissions| SNS
```

### Architecture explanation

1. **Amazon S3 input:** Stores uploaded CSV and JSON source files.
2. **Amazon EventBridge S3 rule:** Matches S3 Object Created events for the configured bucket and `input/` prefix.
3. **AWS Lambda:** Decodes the object key, filters supported files, checks an idempotency marker and calls Glue `StartJobRun` using Boto3.
4. **AWS Glue:** Reads the source file, checks schema, validates and cleans rows, separates valid and rejected records, removes duplicate employee IDs, transforms data and writes Parquet.
5. **Amazon S3 outputs:** Stores valid data under `Processed/` and rejected records under `Rejected/`.
6. **Amazon EventBridge Glue state rules:** Match Glue job states such as `SUCCEEDED`, `FAILED`, `TIMEOUT` and `STOPPED`.
7. **Amazon SNS:** Sends email notifications to confirmed subscribers.
8. **Amazon CloudWatch:** Stores Lambda and Glue logs, metrics, alarms and dashboard data.
9. **AWS IAM:** Provides service trust relationships and scoped permissions.

## 4. End-to-end flow diagram

![Automated ETL Flow Diagram](docs/images/etl-flow.png)

### Flow summary

`S3 upload → EventBridge → Lambda → Glue → S3 outputs → Glue state EventBridge → SNS email`

- If the file is supported and not already being processed, Lambda starts Glue.
- If the file is unsupported or outside the input prefix, Lambda ignores it.
- If Lambda cannot start Glue, Lambda logs the error, attempts marker cleanup, publishes a trigger-failure email and raises the error for retry handling.
- If Glue processes successfully, the job emits `SUCCEEDED` and EventBridge routes the event to SNS.
- If Glue fails, times out or is stopped, EventBridge routes the failure state to SNS.
- CloudWatch logs provide technical details for investigation.

## 5. AWS services and responsibilities

| Service | Responsibility | Why it is used |
|---|---|---|
| Amazon S3 | Input and output object storage | Durable, scalable object storage |
| Amazon EventBridge | S3 event and Glue job-state routing | Event-driven orchestration without polling |
| AWS Lambda | Event validation and Glue start | Lightweight Python automation |
| AWS Glue | Distributed ETL and Parquet conversion | Managed Spark processing |
| Amazon SNS | Email delivery | Managed notifications |
| Amazon CloudWatch | Logs, metrics, alarms | Monitoring and troubleshooting |
| AWS IAM | Roles and policies | Secure service-to-service access |

## 6. Repository structure

Suggested GitHub layout:

```text
aws-serverless-event-driven-etl/
├── README.md
├── lambda/
│   └── etl_trigger.py
├── glue/
│   └── etl_script.py
├── eventbridge/
│   ├── s3-upload-pattern.json
│   ├── glue-success-pattern.json
│   └── glue-failure-pattern.json
├── iam/
│   ├── lambda-policy.json
│   ├── glue-policy.json
│   └── sns-topic-policy.json
├── sample-data/
│   ├── employee.csv
│   ├── employee_invalid.csv
│   └── employee.json
├── docs/
│   ├── images/
│   │   ├── architecture.png
│   │   └── etl-flow.png
│   ├── screenshots/
│   └── test-cases.md
├── cost-estimation.md
└── cleanup.md
```

Keep credentials, private keys, account-specific secrets and sensitive data out of Git.

## 7. Resource naming and prerequisites

Example configuration (change values to match your deployment):

| Resource | Example |
|---|---|
| AWS Region | `ap-southeast-2` or another single chosen region |
| S3 bucket | `demo-s3-serverless-etl` |
| Lambda function | `etl-trigger-lambda` |
| Glue job | `serverless-etl-glue-job` |
| SNS topic | `serverless-etl-notifications` |
| S3 upload rule | `etl-s3-upload-rule` |
| Glue success rule | `etl-glue-success-rule` |
| Glue failure rule | `etl-glue-failure-rule` |
| Lambda role | `ETL-Lambda-Trigger-Role` |
| Glue role | `ETL-Glue-Execution-Role` |

### Prerequisites

- AWS account with permission to create and configure the listed resources.
- One AWS region chosen for regional services.
- S3 bucket name available globally.
- Email address that can receive and confirm SNS subscription.
- Python and Git for local code preparation.
- Basic familiarity with AWS Console, IAM and S3.
- AWS Glue job role with S3 and CloudWatch access.

Use the same region for Lambda, Glue, EventBridge and SNS unless a deliberate cross-region architecture is implemented. Replace account IDs and ARNs in policies before deployment.

## 8. S3 bucket and folder layout

Example bucket:

```text
demo-s3-serverless-etl/
├── input/
│   ├── employee.csv
│   └── employee.json
├── Processed/
│   └── <run_id>/
│       └── part-*.parquet
├── Rejected/
│   └── <run_id>/
│       └── part-*.parquet
├── scripts/
│   └── etl_script.py
├── temp/
│   └── glue-temporary-files/
└── control/
    └── processing-status/
        └── <object-identity-hash>.json
```

Recommended bucket settings:
- Block all public access.
- Enable versioning if recovery from accidental overwrite is required.
- Enable server-side encryption.
- Use lifecycle rules for temporary and old output data.
- Avoid triggering the upload rule for output prefixes.

**Important:** The event rule must match only `input/`. Otherwise Glue output objects may create additional events and cause recursive processing.

## 9. IAM roles and permissions

Use separate execution roles for Lambda and Glue. Do not put access keys in code or environment variables.

### 9.1 Lambda execution role

Trust entity: `lambda.amazonaws.com`

Attach `AWSLambdaBasicExecutionRole` for CloudWatch logging, then add a custom policy scoped to:
- `s3:GetObject` for the input prefix if Lambda needs to inspect the source.
- `s3:GetObject`, `s3:PutObject`, and `s3:DeleteObject` for processing marker objects.
- `glue:StartJobRun` for the specific Glue job.
- `sns:Publish` for the notification topic, for Lambda trigger-failure emails.

Example policy (replace `ACCOUNT_ID` and region):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadInput",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::demo-s3-serverless-etl/input/*"
    },
    {
      "Sid": "ManageMarkers",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": "arn:aws:s3:::demo-s3-serverless-etl/control/processing-status/*"
    },
    {
      "Sid": "StartSpecificGlueJob",
      "Effect": "Allow",
      "Action": ["glue:StartJobRun"],
      "Resource": "arn:aws:glue:REGION:ACCOUNT_ID:job/serverless-etl-glue-job"
    },
    {
      "Sid": "PublishTriggerFailure",
      "Effect": "Allow",
      "Action": ["sns:Publish"],
      "Resource": "arn:aws:sns:REGION:ACCOUNT_ID:serverless-etl-notifications"
    }
  ]
}
```

### 9.2 Glue execution role

Trust entity: `glue.amazonaws.com`

Attach `AWSGlueServiceRole` or a reviewed equivalent for Glue service operation and CloudWatch logging. Add scoped S3 permissions for:
- Read `input/*`.
- Read `scripts/*`.
- Write `Processed/*` and `Rejected/*`.
- Read/write/delete Glue temporary and Spark event log prefixes as required.

Example custom S3 policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadSourceAndScript",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::demo-s3-serverless-etl/input/*",
        "arn:aws:s3:::demo-s3-serverless-etl/scripts/*"
      ]
    },
    {
      "Sid": "WriteETLOutputs",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": [
        "arn:aws:s3:::demo-s3-serverless-etl/Processed/*",
        "arn:aws:s3:::demo-s3-serverless-etl/Rejected/*",
        "arn:aws:s3:::demo-s3-serverless-etl/temp/*"
      ]
    }
  ]
}
```

If Glue needs to publish its own notification, add `sns:Publish` on the topic. In this design, Glue job-state EventBridge rules deliver status emails, so direct Glue SNS publishing is not necessary.

### 9.3 SNS topic policy

The SNS topic must allow EventBridge to publish. Restrict the principal to `events.amazonaws.com` and the source ARN to the two specific rules.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowETLStateRules",
      "Effect": "Allow",
      "Principal": {
        "Service": "events.amazonaws.com"
      },
      "Action": "sns:Publish",
      "Resource": "arn:aws:sns:REGION:ACCOUNT_ID:serverless-etl-notifications",
      "Condition": {
        "ArnEquals": {
          "aws:SourceArn": [
            "arn:aws:events:REGION:ACCOUNT_ID:rule/etl-glue-success-rule",
            "arn:aws:events:REGION:ACCOUNT_ID:rule/etl-glue-failure-rule"
          ]
        }
      }
    }
  ]
}
```

Retain any existing required topic policy statements. Validate policies in IAM Access Analyzer and test each service permission.

## 10. SNS email notification setup

1. Open Amazon SNS in the deployment region.
2. Create a Standard topic named `serverless-etl-notifications`.
3. Create an Email subscription using the recipient email address.
4. Open the confirmation email and confirm the subscription.
5. Copy the topic ARN.
6. Add the topic ARN to Lambda's `SNS_TOPIC_ARN` environment variable.
7. Configure EventBridge success and failure rules to target this topic.
8. Add the SNS topic policy that allows EventBridge publishing.

An unconfirmed subscription will not receive email. Check the SNS subscription status before testing.

## 11. AWS Glue ETL implementation

### ETL requirements

- Accept CSV and JSON files.
- Verify file can be read.
- Verify required columns exist.
- Trim string fields and normalize values.
- Validate employee ID, name, department, city and salary.
- Reject missing required values.
- Reject invalid or negative salary.
- Remove duplicate employee IDs according to a defined business rule.
- Convert salary to decimal.
- Uppercase department.
- Add source file, run ID and processed timestamp.
- Write valid and rejected records to separate Parquet output prefixes.

### Required schema

| Column | Meaning | Validation |
|---|---|---|
| `employee_id` | Employee business identifier | Required, non-empty |
| `name` | Employee name | Required, non-empty |
| `department` | Department name | Required, non-empty |
| `salary` | Salary amount | Numeric decimal, nonnegative |
| `city` | City | Required, non-empty |

### Job parameters

The Lambda invocation passes:

- `--input_path`: full S3 URI of the uploaded file.
- `--bucket`: bucket name.
- `--source_key`: original S3 key.
- `--run_id`: unique processing run identifier.

The Glue job also requires its normal `--JOB_NAME` parameter.

### ETL behavior

1. Read source based on `.csv` or `.json`.
2. Fail the job if parsing fails or required columns are absent.
3. Clean fields and validate each record.
4. Split valid and invalid records.
5. Detect duplicate IDs within valid records and reject duplicate rows.
6. Transform the retained valid records.
7. Write valid data to `s3://BUCKET/Processed/RUN_ID/`.
8. Write rejected data with `reject_reason` to `s3://BUCKET/Rejected/RUN_ID/`.
9. Commit the Glue job after successful output writing.

For a production pipeline, use a deterministic deduplication rule, such as keeping the latest source update timestamp. Spark's arbitrary first-row selection is not a reliable business rule.

## 12. Lambda and Boto3 trigger implementation

Lambda receives an EventBridge S3 Object Created event.

### Lambda responsibilities

1. Read bucket and object key from the event.
2. URL-decode the object key.
3. Ignore events from other buckets.
4. Ignore objects outside `input/`.
5. Ignore file extensions other than CSV or JSON.
6. Create an idempotency marker for the object identity.
7. Call Glue `StartJobRun`.
8. Pass the input path, bucket, source key and run ID as Glue arguments.
9. Store the Glue JobRunId in the marker.
10. Log success or failure.
11. Publish a trigger-failure SNS message if the Glue job cannot be started.
12. Raise the exception so configured retry handling can occur.

### Lambda environment variables

| Variable | Example |
|---|---|
| `BUCKET_NAME` | `demo-s3-serverless-etl` |
| `GLUE_JOB_NAME` | `serverless-etl-glue-job` |
| `SNS_TOPIC_ARN` | SNS topic ARN |
| `STATUS_PREFIX` | `control/processing-status/` |

Configure a suitable timeout, memory size, execution role and CloudWatch log retention.

## 13. EventBridge configuration

### 13.1 S3 upload rule

Enable S3 EventBridge notifications in the bucket Properties page. Create a rule on the default event bus.

Event pattern:

```json
{
  "source": ["aws.s3"],
  "detail-type": ["Object Created"],
  "detail": {
    "bucket": {
      "name": ["demo-s3-serverless-etl"]
    },
    "object": {
      "key": [
        {
          "prefix": "input/"
        }
      ]
    }
  }
}
```

Target: `etl-trigger-lambda`

The rule filters bucket and input prefix. Lambda performs the file extension check.

### 13.2 Glue success rule

```json
{
  "source": ["aws.glue"],
  "detail-type": ["Glue Job State Change"],
  "detail": {
    "jobName": ["serverless-etl-glue-job"],
    "state": ["SUCCEEDED"]
  }
}
```

Target: SNS topic `serverless-etl-notifications`

### 13.3 Glue failure rule

```json
{
  "source": ["aws.glue"],
  "detail-type": ["Glue Job State Change"],
  "detail": {
    "jobName": ["serverless-etl-glue-job"],
    "state": ["FAILED", "TIMEOUT", "STOPPED"]
  }
}
```

Target: SNS topic `serverless-etl-notifications`

### 13.4 EventBridge retry configuration

For Lambda target delivery:
- Configure retry attempts.
- Configure maximum event age.
- Configure a dead-letter queue if allowed in the project scope; otherwise document exhausted retries and monitor EventBridge metrics.

EventBridge retry applies to failed target delivery. It does not automatically retry a Glue job that has already started and then failed. Glue job retry settings and job-state notification rules handle that separate lifecycle.

## 14. Success and failure email behavior

### Success email

Sent when the Glue job state is `SUCCEEDED`.

The message can include:
- Glue job name.
- Job run ID.
- State.
- Input file and source key, if included in the event or formatted by a notification Lambda.
- Output prefixes.
- Completion timestamp.
- Valid/rejected counts, if added to a custom summary mechanism.

A Glue `SUCCEEDED` event means the job completed successfully. It does not necessarily mean every row was valid; row-level rejected records can exist and still result in a success email.

### Failure email

Sent when the Glue job state is:
- `FAILED`
- `TIMEOUT`
- `STOPPED`

Lambda also publishes a trigger failure notification if it catches an exception while parsing or processing an event or while starting Glue.

### Example success message

```text
Subject: ETL Pipeline - SUCCESS

ETL job completed successfully.

Job: serverless-etl-glue-job
State: SUCCEEDED
Input: input/employee.csv

Valid output:
s3://demo-s3-serverless-etl/Processed/<run_id>/

Rejected output:
s3://demo-s3-serverless-etl/Rejected/<run_id>/

Check CloudWatch for execution logs.
```

### Example failure message

```text
Subject: ETL Pipeline - FAILURE

ETL job failed.

Job: serverless-etl-glue-job
State: FAILED
Input: input/employee_invalid.csv

Please inspect the Glue job run and CloudWatch logs.
```

Direct EventBridge-to-SNS delivery contains the event details, not a fully customized business summary. If a custom email subject, exact exception text, output paths, or record counts are required, add a small notification-formatting Lambda or a persisted run summary. Do not claim record counts or a detailed error unless the pipeline has captured them.

## 15. CloudWatch logging and monitoring

### Lambda log group

`/aws/lambda/etl-trigger-lambda`

Log:
- Event received.
- Bucket and object key.
- File filtered or ignored.
- Marker created or duplicate skipped.
- Glue JobRunId.
- Exception details.
- SNS publish failure, if any.

### Glue logs

Use Glue's CloudWatch logging and metrics. Inspect the job run's driver and executor logs for:
- File read errors.
- Schema validation failure.
- Transformation exceptions.
- S3 permission errors.
- Spark output failures.
- Job timeout and retry activity.

### Dashboard

Suggested dashboard: `Serverless-ETL-Monitoring`

Widgets:
- Lambda Invocations.
- Lambda Errors.
- Lambda Duration.
- Lambda Throttles.
- Glue job run status and duration metrics.
- EventBridge matched events and failed target invocations.
- SNS delivery failures, where available.

### Alarms

Create alarms for:
- Lambda errors greater than zero.
- Lambda throttles greater than zero.
- EventBridge failed target invocations.
- Glue failure/timeout metrics if exposed in the selected Glue metrics namespace.
- SNS delivery failures if supported by the selected metric.

Use SNS for CloudWatch alarm actions. The Glue state EventBridge rules remain the primary job outcome notifications.

## 16. Retries, exception handling and idempotency

### EventBridge target retries

Configure retry attempts and maximum event age for Lambda target delivery. A failed invocation can be retried by EventBridge.

### Glue retries

Set the Glue job's maximum retries based on the workload. Start with a low retry count during development to avoid unexpected cost and repeated processing.

### Lambda exception handling

Catch failures, log the exception, attempt marker cleanup when the Glue job was not started, publish a trigger failure notification and re-raise the exception to allow delivery retry.

### Idempotency

Use an S3 marker created with conditional `IfNoneMatch="*"` to avoid starting multiple jobs for duplicate event delivery.

For robust production behavior:
- Use bucket, key and object version ID or ETag as object identity.
- Persist state and Glue JobRunId.
- Distinguish `STARTING`, `RUNNING`, `SUCCEEDED` and `FAILED`.
- Avoid deleting a marker after a job has successfully started.
- Recover stale `STARTING` markers safely.
- Decide whether a failed input should be manually reprocessed or retried automatically.
- Make output writes isolated by run ID and safe for retries.

A marker based only on bucket/key means a new upload to the same key will be treated as a duplicate. Include version ID or ETag to allow reprocessing new object content.

## 17. Sample input and expected outputs

### Valid CSV

```csv
employee_id,name,department,salary,city
101,Ravi,IT,50000,Bangalore
102,Anu,HR,45000,Chennai
103,Kiran,Finance,60000,Mumbai
```

Expected:
- Three valid records.
- Department values normalized to uppercase.
- Salary represented as decimal.
- Valid Parquet written to Processed.
- Rejected output may be empty or absent if no rejected rows are written.
- Glue state `SUCCEEDED`.
- Success email received.

### Invalid CSV

```csv
employee_id,name,department,salary,city
201,Ravi,IT,50000,Bangalore
202,,HR,45000,Chennai
203,Kiran,Finance,invalid,Mumbai
204,Arun,IT,-5000,Hyderabad
201,Ravi,IT,50000,Bangalore
```

Expected:
- One valid unique record.
- Missing name rejected.
- Invalid salary rejected.
- Negative salary rejected.
- Duplicate employee ID rejected.
- Rejected Parquet includes a reason column.
- Glue state `SUCCEEDED` if row-level rejects are handled normally.
- Success email received with job completion status.

### JSON

```json
[
  {
    "employee_id": "301",
    "name": "Ramesh",
    "department": "IT",
    "salary": "70000",
    "city": "Bangalore"
  },
  {
    "employee_id": "302",
    "name": "Sita",
    "department": "HR",
    "salary": "55000",
    "city": "Chennai"
  }
]
```

Expected:
- JSON detected by Lambda.
- Glue reads JSON.
- Two valid records written as Parquet.
- Success email received.

## 18. Deployment guide

Deploy in this order to avoid missing dependencies.

1. Choose a single AWS region and verify permissions.
2. Create S3 bucket and required prefixes.
3. Enable S3 EventBridge notifications.
4. Create SNS topic and email subscription.
5. Confirm SNS subscription.
6. Create Lambda execution role and policy.
7. Create Glue execution role and policy.
8. Upload Glue ETL script to `scripts/`.
9. Create Glue job and configure script path, role, parameters, worker settings, retries and timeout.
10. Create Lambda function and configure its environment variables and role.
11. Deploy Lambda trigger code.
12. Create S3 upload EventBridge rule targeting Lambda.
13. Create Glue success EventBridge rule targeting SNS.
14. Create Glue failure EventBridge rule targeting SNS.
15. Update SNS topic policy to allow EventBridge.
16. Configure CloudWatch logs, retention, dashboard and alarms.
17. Upload a valid CSV and verify end-to-end success.
18. Upload invalid-schema input and verify failure email.
19. Upload row-level invalid data and verify rejected output behavior.
20. Capture screenshots and logs for project evidence.

## 19. Test plan and demonstration

| ID | Scenario | Expected result |
|---|---|---|
| TC01 | Upload valid CSV | Lambda starts Glue |
| TC02 | Valid CSV ETL | Valid Parquet created |
| TC03 | Row-level invalid data | Invalid rows in Rejected |
| TC04 | Duplicate employee IDs | Duplicate records rejected |
| TC05 | Upload valid JSON | JSON processed |
| TC06 | Upload unsupported TXT | Lambda ignores file |
| TC07 | Missing required columns | Glue fails |
| TC08 | Glue runtime exception | Failure email |
| TC09 | Glue succeeds | Success email |
| TC10 | Glue timeout | Failure email |
| TC11 | Glue stopped | Failure email |
| TC12 | Lambda cannot start Glue | Trigger failure email |
| TC13 | Duplicate EventBridge event | Duplicate job start prevented |
| TC14 | EventBridge target transient failure | Retry occurs |
| TC15 | SNS subscription unconfirmed | No email until confirmed |
| TC16 | Output upload occurs | No recursive input trigger |

### Demonstration evidence

Capture:
- S3 bucket folders and input upload.
- EventBridge upload rule and matched event.
- Lambda invocation log and Glue JobRunId.
- Glue job run details.
- Processed Parquet output.
- Rejected Parquet output and rejection reasons.
- SNS confirmed subscription.
- Success email.
- Failure email.
- CloudWatch error log.
- GitHub repository and commit history.

## 20. Troubleshooting

| Issue | Check |
|---|---|
| Lambda not invoked | S3 EventBridge notification enabled, rule pattern, region, target permissions |
| Missing bucket/key in Lambda | Actual EventBridge event structure and key decoding |
| Glue job not started | Lambda IAM `glue:StartJobRun`, job name, region |
| Glue script argument error | Required job arguments and exact names |
| Input path not found | Bucket/key spelling, prefix, uploaded filename, role access |
| Missing required columns | CSV header, JSON schema, case-sensitive field names |
| Glue cannot write Parquet | Glue role S3 permissions, output path and KMS policy |
| Failure email not received | Glue state rule, SNS topic target, subscription confirmation, topic policy |
| Success email sent for rejected rows | Expected: row-level rejects do not necessarily fail the job |
| Duplicate Glue runs | Marker identity, conditional S3 write, event delivery retries |
| Output causes repeated processing | EventBridge rule must match only `input/` |
| CloudWatch logs missing | Execution role logging permissions, correct region and log group |
| Glue timeout | Worker capacity, data size, job timeout and Spark logs |

## 21. Cost estimation

AWS costs vary by region, data size, runtime, request volume, worker type and current pricing. Estimate each service using the AWS Pricing Calculator and validate actual spend in Cost Explorer.

| Service | Cost drivers | Optimization |
|---|---|---|
| S3 | Storage, PUT/GET requests, versioning, retrieval | Lifecycle policies, remove test data |
| EventBridge | Events ingested and processed | Narrow event patterns |
| Lambda | Invocations, memory and duration | Filter early, keep trigger lightweight |
| Glue | Worker capacity and job duration | Small worker configuration for testing |
| SNS | Publish volume and email delivery | Notify only on meaningful state changes |
| CloudWatch | Log ingestion, retention, alarms, dashboards | Retention policy, avoid verbose logs |

Glue is likely to dominate compute spend for a small, infrequently run pipeline. Avoid leaving repeated test jobs running and clean temporary data after the demonstration.

## 22. Security and operational recommendations

- Keep S3 Block Public Access enabled.
- Use encryption at rest and TLS in transit.
- Use separate IAM roles for Lambda and Glue.
- Restrict policies to the required bucket prefixes, job and topic.
- Do not store credentials in source code.
- Do not log sensitive row data.
- Set CloudWatch log retention.
- Use a controlled notification recipient list.
- Protect output prefixes from unintended overwrites.
- Use object versioning or a clear reprocessing strategy.
- Add a stale-marker recovery approach.
- Verify SNS topic policies and IAM permissions.
- Review resource cost before increasing Glue workers or retry counts.

## 23. Cleanup procedure

After completing the demonstration:

1. Disable the S3 upload EventBridge rule.
2. Disable Glue success and failure EventBridge rules.
3. Delete the Lambda function.
4. Delete the Glue job.
5. Delete Glue script and output objects from S3.
6. Delete processing markers and temporary files.
7. Delete S3 object versions and delete markers if versioning is enabled.
8. Empty and delete the S3 bucket.
9. Delete the SNS subscription and topic.
10. Delete CloudWatch dashboard and project-specific alarms.
11. Delete custom IAM policies.
12. Delete Lambda and Glue roles when no longer used.
13. Verify there are no remaining billable resources.

Delete only project-specific resources. Do not remove shared IAM roles, policies, buckets or topics used by other workloads.

## 24. Project completion checklist

- [ ] S3 bucket created and secured.
- [ ] Input, Processed, Rejected, scripts, temp and control prefixes prepared.
- [ ] S3 EventBridge notifications enabled.
- [ ] Lambda role and scoped policy configured.
- [ ] Glue role and scoped policy configured.
- [ ] SNS topic created and email subscription confirmed.
- [ ] Glue script uploaded and job configured.
- [ ] Lambda Python/Boto3 trigger deployed.
- [ ] S3 upload EventBridge rule created.
- [ ] Glue success rule created.
- [ ] Glue failure rule created.
- [ ] SNS topic policy permits EventBridge.
- [ ] Lambda trigger failure notification verified.
- [ ] Glue success email verified.
- [ ] Glue failure email verified.
- [ ] CSV and JSON processing verified.
- [ ] Invalid records written to Rejected.
- [ ] Duplicate record handling verified.
- [ ] EventBridge and Glue retry settings configured.
- [ ] Duplicate event protection tested.
- [ ] CloudWatch logs, metrics, alarms and dashboard configured.
- [ ] GitHub repository contains code, diagrams, test evidence and documentation.
- [ ] Cost estimation and cleanup procedure documented.
- [ ] End-to-end demonstration completed.

---

## Final expected result

After deployment, the pipeline should run automatically whenever a supported CSV or JSON file is uploaded to the configured S3 `input/` prefix.

**Success path:** S3 upload → EventBridge → Lambda → Glue → Processed/Rejected Parquet → Glue `SUCCEEDED` event → SNS success email.

**Failure path:** S3 upload → EventBridge → Lambda → Glue → file/schema/runtime failure → Glue failure state event → SNS failure email.

**Trigger failure path:** EventBridge → Lambda → Glue start failure → Lambda exception logging and SNS trigger-failure email.

CloudWatch provides the logs and metrics needed to trace the execution and troubleshoot problems.

> This README describes the intended architecture and deployment. Verify each resource, permission, event pattern, script and email delivery in your own AWS account before presenting the pipeline as operational.
