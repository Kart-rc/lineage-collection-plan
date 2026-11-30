variable "producer_name" {
  type        = string
  description = "Producer workload identifier (e.g. otel-demo)."
}

variable "environment" {
  type        = string
  description = "Environment name (dev, stage, prod)."
}

variable "aws_region" {
  type        = string
  description = "AWS region for the producer account."
  default     = "us-east-1"
}

variable "platform_account_id" {
  type        = string
  description = "AWS account ID hosting the lineage platform."
}

variable "platform_firehose_destination_arn" {
  type        = string
  description = "Platform Kinesis Data Firehose delivery stream ARN."
}

variable "platform_msk_cluster_arn" {
  type        = string
  description = "Platform MSK cluster ARN."
}

variable "platform_evidence_lake_bucket_arn" {
  type        = string
  description = "Platform S3 evidence lake bucket ARN (denied to producers)."
}

variable "platform_otlp_endpoint" {
  type        = string
  description = "PrivateLink OTLP collector endpoint in the platform account."
}

variable "log_group_names" {
  type        = list(string)
  description = "Producer CloudWatch log groups to forward via subscription filter."
}

variable "producer_oidc_provider_arn" {
  type        = string
  description = "Producer account OIDC provider ARN."
}

variable "producer_oidc_issuer_url" {
  type        = string
  description = "Producer account OIDC issuer URL."
}

variable "producer_service_account_subject" {
  type        = string
  description = "Producer Kubernetes service account subject."
}
