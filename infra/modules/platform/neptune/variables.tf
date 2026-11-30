variable "name_prefix" {
  type        = string
  description = "Naming prefix for Neptune resources."
}

variable "data_subnet_ids" {
  type        = list(string)
  description = "Isolated data subnet IDs."
}

variable "neptune_sg_id" {
  type        = string
  description = "Security group ID protecting Neptune Bolt (8182)."
}

variable "kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Neptune storage encryption."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for Neptune CloudWatch audit logs."
}

variable "engine_version" {
  type        = string
  description = "Neptune engine version."
  default     = "1.3.2.1"
}

variable "instance_class" {
  type        = string
  description = "Neptune DB instance class."
  default     = "db.r6g.large"
}

variable "instance_count" {
  type        = number
  description = "Total Neptune instances (1 writer + 2 readers across 3 AZs)."
  default     = 3

  validation {
    condition     = var.instance_count >= 3
    error_message = "Neptune requires at least 3 instances (1 writer + 2 readers) for Multi-AZ HA."
  }
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
