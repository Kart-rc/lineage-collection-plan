variable "name_prefix" {
  type        = string
  description = "Naming prefix for VPC and network resources."
}

variable "vpc_cidr" {
  type        = string
  description = "IPv4 CIDR block for the platform VPC."
  default     = "10.40.0.0/16"
}

variable "availability_zones" {
  type        = list(string)
  description = "Three availability zones for Multi-AZ subnets."
}

variable "private_subnet_cidrs" {
  type        = list(string)
  description = "Three private compute subnet CIDRs."
}

variable "data_subnet_cidrs" {
  type        = list(string)
  description = "Three isolated data subnet CIDRs."
}

variable "logs_kms_key_arn" {
  type        = string
  description = "KMS CMK ARN used to encrypt VPC flow logs."
}

variable "producer_vpce_sg_ids" {
  type        = list(string)
  description = "Optional security group IDs for producer PrivateLink connectivity to MSK."
  default     = []
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
