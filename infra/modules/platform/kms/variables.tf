variable "name_prefix" {
  type        = string
  description = "Naming prefix for KMS resources (e.g. lineage-dev)."
}

variable "kms_admin_role_arn" {
  type        = string
  description = "IAM role ARN authorized to administer KMS key policies and rotation."
}

variable "deletion_window_in_days" {
  type        = number
  description = "KMS key deletion waiting window in days (7-30)."
  default     = 30

  validation {
    condition     = var.deletion_window_in_days >= 7 && var.deletion_window_in_days <= 30
    error_message = "deletion_window_in_days must be between 7 and 30."
  }
}

variable "tags" {
  type        = map(string)
  description = "Common resource tags."
  default     = {}
}
