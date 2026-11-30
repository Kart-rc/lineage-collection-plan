variable "name_prefix" {
  type        = string
  description = "Naming prefix for Aurora PostgreSQL resources."
}

variable "data_subnet_ids" {
  type        = list(string)
  description = "Isolated data subnet IDs."
}

variable "aurora_sg_id" {
  type        = string
  description = "Security group ID protecting Aurora PostgreSQL (5432)."
}

variable "kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Aurora storage and Performance Insights."
}

variable "secrets_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for RDS-managed Secrets Manager master secret."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Aurora CloudWatch logs."
}

variable "engine_version" {
  type        = string
  description = "Aurora PostgreSQL engine version."
  default     = "16.4"
}

variable "database_name" {
  type        = string
  description = "Initial Aurora PostgreSQL database name."
  default     = "lineage"
}

variable "master_username" {
  type        = string
  description = "Aurora PostgreSQL master username (password managed via Secrets Manager)."
  default     = "lineage_admin"
}

variable "instance_class" {
  type        = string
  description = "Aurora instance class."
  default     = "db.r6g.large"
}

variable "instance_count" {
  type        = number
  description = "Number of Multi-AZ Aurora instances."
  default     = 2

  validation {
    condition     = var.instance_count >= 2
    error_message = "Aurora requires at least 2 instances for Multi-AZ availability."
  }
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
