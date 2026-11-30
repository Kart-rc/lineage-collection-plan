variable "name_prefix" {
  type        = string
  description = "Naming prefix for EKS cluster and IRSA roles."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private compute subnet IDs for EKS."
}

variable "eks_cluster_sg_id" {
  type        = string
  description = "Security group ID for the EKS private control plane."
}

variable "eks_secrets_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Kubernetes secrets envelope encryption."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for EKS control plane logs."
}

variable "kubernetes_version" {
  type        = string
  description = "EKS Kubernetes version."
  default     = "1.30"
}

variable "kubernetes_namespace" {
  type        = string
  description = "Kubernetes namespace hosting platform service accounts."
  default     = "lineage-platform"
}

variable "oidc_thumbprint" {
  type        = string
  description = "TLS thumbprint for EKS OIDC provider."
  default     = "9e99a48a9960b14926bb7f3b02e22da2b0ab7280"
}

variable "ci_oidc_issuer_url" {
  type        = string
  description = "CI OIDC issuer URL (zero static credentials)."
  default     = "https://token.actions.githubusercontent.com"
}

variable "ci_oidc_thumbprint" {
  type        = string
  description = "CI OIDC TLS thumbprint."
  default     = "6938fd4d98bab03faadb97b34396831e3780aea1"
}

variable "ci_oidc_subject_pattern" {
  type        = string
  description = "Allowed OIDC sub claim pattern for CI runners."
  default     = "repo:lineage-org/*:ref:refs/heads/*"
}

variable "neptune_cluster_resource_id" {
  type        = string
  description = "Neptune cluster resource ID."
}

variable "neptune_kms_key_arn" {
  type        = string
  description = "Neptune KMS CMK ARN."
}

variable "msk_cluster_arn" {
  type        = string
  description = "MSK cluster ARN."
}

variable "msk_kms_key_arn" {
  type        = string
  description = "MSK KMS CMK ARN."
}

variable "aurora_cluster_resource_id" {
  type        = string
  description = "Aurora cluster resource ID."
}

variable "aurora_kms_key_arn" {
  type        = string
  description = "Aurora KMS CMK ARN."
}

variable "evidence_lake_bucket_arn" {
  type        = string
  description = "S3 evidence lake bucket ARN."
}

variable "s3_kms_key_arn" {
  type        = string
  description = "S3 evidence lake KMS CMK ARN."
}

variable "glue_database_arn" {
  type        = string
  description = "Glue database ARN."
}

variable "gw_access_raw_table_arn" {
  type        = string
  description = "Glue gw_access_raw Iceberg table ARN."
}

variable "glue_kms_key_arn" {
  type        = string
  description = "Glue catalog KMS CMK ARN."
}

variable "opensearch_domain_arn" {
  type        = string
  description = "OpenSearch domain ARN."
}

variable "opensearch_kms_key_arn" {
  type        = string
  description = "OpenSearch KMS CMK ARN."
}

variable "secrets_kms_key_arn" {
  type        = string
  description = "Secrets Manager KMS CMK ARN."
}

variable "github_app_secret_arn" {
  type        = string
  description = "Scoped Secrets Manager ARN for the PR bot GitHub App key."
}

variable "remediation_pause_state_machine_arn" {
  type        = string
  description = "Step Functions ARN for automated circuit-breaker pause."
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
