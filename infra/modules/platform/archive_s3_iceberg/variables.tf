variable "name_prefix" {
  type        = string
  description = "Naming prefix for S3 evidence lake, Glue, Lake Formation, and Firehose."
}

variable "kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for S3 buckets and Firehose."
}

variable "glue_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Glue Data Catalog encryption."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Firehose CloudWatch logs."
}

variable "lakeformation_admin_arn" {
  type        = string
  description = "IAM principal ARN registered as Lake Formation data lake admin."
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
