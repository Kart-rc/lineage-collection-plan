variable "name_prefix" {
  type        = string
  description = "Naming prefix for Bedrock egress resources."
}

variable "vpc_id" {
  type        = string
  description = "Platform VPC ID."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private compute subnet IDs hosting the Bedrock Runtime VPC endpoint."
}

variable "model_assisted_extractor_sg_id" {
  type        = string
  description = "Security group ID assigned to model-assisted-extractor pods."
}

variable "model_assisted_extractor_role_arn" {
  type        = string
  description = "IRSA role ARN for model-assisted-extractor."
}

variable "model_assisted_extractor_role_name" {
  type        = string
  description = "IRSA role name for model-assisted-extractor."
}

variable "approved_bedrock_model_arns" {
  type        = list(string)
  description = "Allow-list of approved Bedrock foundation model ARNs (XC-6)."
}

variable "neptune_cluster_resource_id" {
  type        = string
  description = "Neptune cluster resource ID (explicitly denied)."
}

variable "aurora_cluster_resource_id" {
  type        = string
  description = "Aurora cluster resource ID (explicitly denied)."
}

variable "evidence_lake_bucket_arn" {
  type        = string
  description = "S3 evidence lake bucket ARN (explicitly denied)."
}

variable "msk_cluster_arn" {
  type        = string
  description = "MSK cluster ARN (explicitly denied)."
}

variable "opensearch_domain_arn" {
  type        = string
  description = "OpenSearch domain ARN (explicitly denied)."
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
