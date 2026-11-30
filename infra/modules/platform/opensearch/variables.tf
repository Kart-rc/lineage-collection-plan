variable "name_prefix" {
  type        = string
  description = "Naming prefix for OpenSearch domain."
}

variable "data_subnet_ids" {
  type        = list(string)
  description = "Three isolated data subnet IDs for OpenSearch."
}

variable "opensearch_sg_id" {
  type        = string
  description = "Security group ID protecting OpenSearch HTTPS (443)."
}

variable "kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for OpenSearch encryption at rest."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "Customer-managed KMS key ARN for OpenSearch CloudWatch logs."
}

variable "master_user_arn" {
  type        = string
  description = "IAM role ARN designated as OpenSearch fine-grained access master user."
}

variable "engine_version" {
  type        = string
  description = "OpenSearch engine version."
  default     = "OpenSearch_2.13"
}

variable "instance_type" {
  type        = string
  description = "OpenSearch data node instance type."
  default     = "r6g.large.search"
}

variable "instance_count" {
  type        = number
  description = "Number of OpenSearch data nodes (multiple of 3)."
  default     = 3
}

variable "master_instance_type" {
  type        = string
  description = "OpenSearch dedicated master instance type."
  default     = "m6g.large.search"
}

variable "ebs_volume_size" {
  type        = number
  description = "EBS gp3 volume size per node in GiB."
  default     = 100
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
