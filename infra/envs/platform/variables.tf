variable "environment" {
  type        = string
  description = "Deployment environment (dev, stage, prod)."

  validation {
    condition     = contains(["dev", "stage", "prod"], var.environment)
    error_message = "environment must be one of dev, stage, or prod."
  }
}

variable "aws_region" {
  type        = string
  description = "AWS region for the lineage platform account."
  default     = "us-east-1"
}

variable "vpc_cidr" {
  type        = string
  description = "CIDR block for the platform VPC."
  default     = "10.40.0.0/16"
}

variable "availability_zones" {
  type        = list(string)
  description = "Three availability zones for Multi-AZ deployment."
}

variable "private_subnet_cidrs" {
  type        = list(string)
  description = "Three private compute subnet CIDRs."
}

variable "data_subnet_cidrs" {
  type        = list(string)
  description = "Three isolated data subnet CIDRs."
}

variable "kms_admin_role_arn" {
  type        = string
  description = "IAM role ARN authorized for KMS key administration."
}

variable "lakeformation_admin_arn" {
  type        = string
  description = "IAM principal ARN for Lake Formation data lake admin."
}

variable "opensearch_master_user_arn" {
  type        = string
  description = "IAM role ARN for OpenSearch fine-grained master user."
}

variable "github_app_secret_arn" {
  type        = string
  description = "Secrets Manager ARN holding the PR bot GitHub App private key."
}

variable "remediation_pause_state_machine_arn" {
  type        = string
  description = "Step Functions ARN for circuit-breaker remediation pause."
}

variable "approved_bedrock_model_arns" {
  type        = list(string)
  description = "Allow-list of approved Bedrock model ARNs for model-assisted-extractor (XC-6)."
}

variable "neptune_instance_class" {
  type        = string
  description = "Neptune DB instance class."
  default     = "db.r6g.large"
}

variable "msk_broker_instance_type" {
  type        = string
  description = "MSK broker instance type."
  default     = "kafka.m7g.large"
}

variable "aurora_instance_class" {
  type        = string
  description = "Aurora PostgreSQL instance class."
  default     = "db.r6g.large"
}

variable "opensearch_instance_type" {
  type        = string
  description = "OpenSearch data node instance type."
  default     = "r6g.large.search"
}

variable "producer_vpce_sg_ids" {
  type        = list(string)
  description = "Optional security group IDs for producer PrivateLink ingress to MSK."
  default     = []
}
