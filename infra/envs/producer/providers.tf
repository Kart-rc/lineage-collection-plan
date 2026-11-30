provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "lineage-producer-onboarding"
      Environment = var.environment
      ManagedBy   = "terraform"
      Security    = "metadata-only-xc1"
    }
  }
}
