variable "name_prefix" {
  type        = string
  description = "Naming prefix for the producer account onboarding resources."
}

variable "platform_account_id" {
  type        = string
  description = "AWS account ID hosting the lineage platform."
}

variable "platform_firehose_destination_arn" {
  type        = string
  description = "Platform Kinesis Data Firehose delivery stream ARN for gateway access logs."
}

variable "platform_msk_cluster_arn" {
  type        = string
  description = "Platform MSK cluster ARN for scoped producer writes."
}

variable "platform_evidence_lake_bucket_arn" {
  type        = string
  description = "Platform S3 evidence lake bucket ARN (explicitly denied to producer roles)."
}

variable "platform_otlp_endpoint" {
  type        = string
  description = "PrivateLink OTLP collector endpoint in the platform account."
}

variable "log_group_names" {
  type        = list(string)
  description = "Producer CloudWatch log groups subscribed to lineage Firehose."
}

variable "log_filter_pattern" {
  type        = string
  description = "CloudWatch Logs subscription filter pattern excluding raw payloads."
  default     = "{ $.route_template = \"*\" && $.status_code = * }"
}

variable "producer_oidc_provider_arn" {
  type        = string
  description = "OIDC provider ARN in the producer account for OpenLineage producer IRSA."
}

variable "producer_oidc_issuer_url" {
  type        = string
  description = "OIDC issuer URL in the producer account."
}

variable "producer_service_account_subject" {
  type        = string
  description = "Kubernetes service account sub claim for the OpenLineage producer."
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
