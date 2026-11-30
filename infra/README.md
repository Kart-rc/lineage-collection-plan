# Lineage Platform & Producer Infrastructure (`infra/`)

Terraform infrastructure (Terraform `>= 1.6.0`, AWS Provider `~> 5.0`) for the
Metadata-Only Data Lineage Platform (`WP-52`), following
`docs/02-architecture-and-deployment.md` and `factory/specs/requirements.yaml` (`XC-6`, `XC-1`, `XC-3`).

## Account & Module Topology

- **Platform Account (`infra/envs/platform` -> `infra/modules/platform/*`)**
  - `kms`: Customer-managed KMS keys (`enable_key_rotation = true`) with least-privilege key policies for every datastore and log sink (`neptune`, `msk`, `aurora`, `archive_s3_iceberg`, `opensearch`, `cloudwatch_logs`, `eks_secrets`, `glue_catalog`, `secrets_manager`).
  - `vpc`: Private compute subnets + isolated data subnets (`map_public_ip_on_launch = false`), locked default SG, KMS-encrypted VPC flow logs, private gateway (`s3`) and interface VPC endpoints (`kms`, `sts`, `logs`, `secretsmanager`, `glue`, `monitoring`, `ecr.api`, `ecr.dkr`), and zero `0.0.0.0/0` ingress rules.
  - `neptune`: Multi-AZ Neptune cluster (1 writer + 2 readers), `neptune_enforce_ssl = "1"`, `neptune_enable_audit_log = "1"`, IAM DB auth, KMS CMK at rest, `publicly_accessible = false`.
  - `msk`: Amazon MSK cluster hosting `lineage.evidence`, `lineage.unit-snapshots`, and `lineage.changes`, TLS client-broker & in-cluster encryption, KMS CMK at rest, SASL/IAM auth only, `auto.create.topics.enable = false`, replication factor 3, `min.insync.replicas = 2`.
  - `aurora`: Multi-AZ Aurora PostgreSQL cluster (`rds.force_ssl = "1"`, IAM DB auth, KMS CMK at rest, `manage_master_user_password = true` with KMS-encrypted Secrets Manager rotation, Performance Insights KMS-encrypted, `publicly_accessible = false`).
  - `archive_s3_iceberg`: Dedicated access-logs bucket + raw evidence lake S3 bucket (`public_access_block`, `BucketOwnerEnforced`, versioning, KMS CMK + bucket key, lifecycle, `aws:SecureTransport` + KMS `PutObject` policy), Glue catalog SSE-KMS encryption, `lineage_evidence_lake` Glue DB + Iceberg tables (`raw_evidence`, `gw_access_raw`), Lake Formation registration, and CMK-encrypted Firehose delivery stream.
  - `opensearch`: VPC-only OpenSearch domain, KMS CMK at rest, node-to-node encryption, HTTPS TLS 1.2+, IAM fine-grained access control, scoped access policy, KMS-encrypted audit/slow logs.
  - `eks_irsa`: Private EKS cluster (`endpoint_public_access = false`), KMS secrets encryption, all 5 control-plane log types, OIDC provider, 14 least-privilege per-service IRSA roles, and OIDC-federated `ci_lineage_runner` role (zero `aws_iam_access_key`).
  - `bedrock_egress`: Dedicated Bedrock Runtime interface VPC endpoint (`com.amazonaws.<region>.bedrock-runtime`) + VPCE policy + `model-assisted-extractor` IAM policy enforcing approved model ARNs, `aws:SourceVpce`, and explicit `Deny` on Neptune, Aurora, OpenSearch, MSK, S3 evidence lake, and Secrets Manager (`XC-6`, `S-XC-06`).

- **Producer Account (`infra/envs/producer` -> `infra/modules/producer_onboarding`)**
  - CloudWatch Logs subscription filter forwarding to platform Firehose destination.
  - Scoped `openlineage_producer` IAM role (no static keys, no access to Neptune, Aurora, OpenSearch, Secrets Manager, S3 evidence lake, or Bedrock).
  - Metadata-only OTel Collector config template (`templates/otelcol-metadata-only.yaml.tftpl`) omitting `docker_stats`/`host_metrics`, stripping sensitive payload/PII attributes (`XC-1`, `S-XC-08`), and configuring bounded async droppable export (`XC-3`).

## Policy Checks & Approvals

- Static policy verification: `python3 infra/policy_check.py infra/` (must return `0` findings).
- Named-person plan diff approval workflow: `python3 infra/approvals/validate_approvals.py`.
- External IaC tooling (when installed / Docker daemon active):
  - `terraform fmt -check -recursive infra/`
  - `terraform init -backend=false && terraform validate` in `infra/envs/platform` and `infra/envs/producer`
  - `checkov -d infra/ --config-file infra/.checkov.yaml`
  - `trivy config infra/ --severity LOW,MEDIUM,HIGH,CRITICAL --exit-code 1`
