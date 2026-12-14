# FactoryPulse AWS deployment design

This folder contains a Terraform foundation for the private, encrypted S3 data
lake. It does not create chargeable MSK, EMR, RDS, ElastiCache, MWAA, or ECS
clusters; those require a reviewed account/VPC design, workload sizing, and
cost approval. The local single-broker Compose stack is not an HA template.

## Target service mapping

| FactoryPulse service | AWS deployment target |
| --- | --- |
| Kafka topics | Amazon MSK, TLS/SASL IAM authentication, three or more brokers across AZs |
| Structured Streaming and batch Spark | Amazon EMR on EKS or EMR Serverless; checkpoint state on S3 |
| Bronze / Silver / Gold Parquet | Private S3 bucket created by `terraform/` |
| Redis live state | Amazon ElastiCache for Redis, TLS and authentication enabled |
| PostgreSQL serving/registry | Amazon RDS for PostgreSQL, private subnets and automated backups |
| Airflow schedules | Amazon MWAA with private networking and least-privilege S3 access |
| FastAPI services | ECS Fargate services behind an internal/public ALB as approved |
| React dashboard | Private build artifact in S3, CloudFront with HTTPS and an approved auth layer |
| Logs and alarms | CloudWatch logs, metrics, alarms, and retention policies |
| ML artifact | Versioned model in S3; grant read access only to the streaming role |

Use private subnets for MSK, Spark, Redis, RDS, MWAA, and API tasks. Expose only
the authenticated HTTPS frontend/API entry point. Restrict security groups to
service-to-service ports, require TLS in transit, and use Secrets Manager for
database, Redis, and Kafka credentials. Assign separate IAM task/execution roles;
do not place AWS keys or passwords in Terraform variables, task definitions, or
container images.

## Data and checkpoint paths

Configure Spark lake paths as:

```text
s3a://<data_lake_bucket>/bronze/telemetry/
s3a://<data_lake_bucket>/bronze/production/
s3a://<data_lake_bucket>/silver/
s3a://<data_lake_bucket>/gold/
s3a://<data_lake_bucket>/checkpoints/<query-name>/
```

Keep checkpoint prefixes stable across routine restarts. Change a checkpoint
prefix only for an intentional query/state migration, and document the replay
and sink-idempotency plan before doing so. Use event ID as the sink key and retain
Kafka data long enough to cover the approved recovery objective.

Use MSK TLS endpoints and update `KAFKA_BOOTSTRAP_SERVERS`, topic names,
`KAFKA_MAX_OFFSETS_PER_TRIGGER`, and the producer/Spark authentication options
for the selected MSK auth mode. Use `s3a://` paths plus the EMR task role, not
static access keys. Set `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER`, and
`POSTGRES_PASSWORD` through Secrets Manager integration; enable RDS TLS. Use
`REDIS_HOST`, `REDIS_PORT`, and TLS/auth settings for ElastiCache. Configure
`MODEL_ARTIFACT_PATH` to the versioned model downloaded to the Spark driver or
loaded from an approved model-serving endpoint.

## Provision the S3 foundation

Run from this directory using an AWS role/profile configured outside the
repository:

```powershell
terraform -chdir=terraform init
terraform -chdir=terraform fmt -check
terraform -chdir=terraform validate
terraform -chdir=terraform plan -var="aws_region=ap-south-1"
```

Review the account, region, bucket name, retention policy, and estimated costs
before applying. `terraform apply` is intentionally a separate, human-approved
step. State must be stored in an approved encrypted remote backend with locking;
the local Terraform state must not be committed.

The bucket enforces private access, TLS, server-side encryption, versioning, and
noncurrent-version retention. Review lifecycle timing with the data owner before
deployment. Add AWS-managed KMS keys and explicit service-role policies if the
organization requires customer-managed encryption keys.

## Final deployment gates

Before deploying application services, provision and review the VPC/subnets,
security groups, MSK cluster/topics, EMR execution role, ElastiCache, RDS,
MWAA, ECS/ALB, CloudFront authentication, Secrets Manager entries, backups,
alerts, budgets, and log retention. Build signed images in CI, run database
migrations as a one-off task, verify health checks, then deploy the dashboard
and APIs. Exercise broker/worker recovery and load-test in a staging environment
before production. This repository does not contain account credentials or
claim that AWS resources have been deployed.
