variable "name_prefix" {
  type        = string
  description = "Naming prefix for MSK resources."
}

variable "data_subnet_ids" {
  type        = list(string)
  description = "Three isolated data subnet IDs for MSK brokers."
}

variable "msk_sg_id" {
  type        = string
  description = "Security group ID protecting MSK SASL/IAM TLS (9098)."
}

variable "kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for MSK storage encryption."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for MSK CloudWatch broker logs."
}

variable "kafka_version" {
  type        = string
  description = "Apache Kafka version on MSK."
  default     = "3.6.0"
}

variable "number_of_broker_nodes" {
  type        = number
  description = "Total MSK broker nodes across 3 AZs (multiple of 3)."
  default     = 3

  validation {
    condition     = var.number_of_broker_nodes >= 3 && var.number_of_broker_nodes % 3 == 0
    error_message = "number_of_broker_nodes must be a positive multiple of 3 for Multi-AZ replication."
  }
}

variable "broker_instance_type" {
  type        = string
  description = "MSK broker instance type."
  default     = "kafka.m7g.large"
}

variable "ebs_volume_size" {
  type        = number
  description = "Per-broker EBS storage size in GiB."
  default     = 250
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
