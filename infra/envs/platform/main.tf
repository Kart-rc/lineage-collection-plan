locals {
  name_prefix = "lineage-${var.environment}"
  common_tags = {
    Project     = "lineage-platform"
    Environment = var.environment
    ManagedBy   = "terraform"
    Security    = "metadata-only-xc1"
  }
}

module "kms" {
  source = "../../modules/platform/kms"

  name_prefix        = local.name_prefix
  kms_admin_role_arn = var.kms_admin_role_arn
  tags               = local.common_tags
}

module "vpc" {
  source = "../../modules/platform/vpc"

  name_prefix          = local.name_prefix
  vpc_cidr             = var.vpc_cidr
  availability_zones   = var.availability_zones
  private_subnet_cidrs = var.private_subnet_cidrs
  data_subnet_cidrs    = var.data_subnet_cidrs
  logs_kms_key_arn     = module.kms.cloudwatch_logs_key_arn
  producer_vpce_sg_ids = var.producer_vpce_sg_ids
  tags                 = local.common_tags
}

module "neptune" {
  source = "../../modules/platform/neptune"

  name_prefix      = local.name_prefix
  data_subnet_ids  = module.vpc.data_subnet_ids
  neptune_sg_id    = module.vpc.neptune_sg_id
  kms_key_arn      = module.kms.neptune_key_arn
  logs_kms_key_arn = module.kms.cloudwatch_logs_key_arn
  instance_class   = var.neptune_instance_class
  instance_count   = 3
  tags             = local.common_tags
}

module "msk" {
  source = "../../modules/platform/msk"

  name_prefix            = local.name_prefix
  data_subnet_ids        = module.vpc.data_subnet_ids
  msk_sg_id              = module.vpc.msk_sg_id
  kms_key_arn            = module.kms.msk_key_arn
  logs_kms_key_arn       = module.kms.cloudwatch_logs_key_arn
  number_of_broker_nodes = 3
  broker_instance_type   = var.msk_broker_instance_type
  tags                   = local.common_tags
}

module "aurora" {
  source = "../../modules/platform/aurora"

  name_prefix         = local.name_prefix
  data_subnet_ids     = module.vpc.data_subnet_ids
  aurora_sg_id        = module.vpc.aurora_sg_id
  kms_key_arn         = module.kms.aurora_key_arn
  secrets_kms_key_arn = module.kms.secrets_manager_key_arn
  logs_kms_key_arn    = module.kms.cloudwatch_logs_key_arn
  instance_class      = var.aurora_instance_class
  instance_count      = 2
  tags                = local.common_tags
}

module "archive_s3_iceberg" {
  source = "../../modules/platform/archive_s3_iceberg"

  name_prefix             = local.name_prefix
  kms_key_arn             = module.kms.archive_s3_iceberg_key_arn
  glue_kms_key_arn        = module.kms.glue_catalog_key_arn
  logs_kms_key_arn        = module.kms.cloudwatch_logs_key_arn
  lakeformation_admin_arn = var.lakeformation_admin_arn
  tags                    = local.common_tags
}

module "opensearch" {
  source = "../../modules/platform/opensearch"

  name_prefix      = local.name_prefix
  data_subnet_ids  = module.vpc.data_subnet_ids
  opensearch_sg_id = module.vpc.opensearch_sg_id
  kms_key_arn      = module.kms.opensearch_key_arn
  logs_kms_key_arn = module.kms.cloudwatch_logs_key_arn
  master_user_arn  = var.opensearch_master_user_arn
  instance_type    = var.opensearch_instance_type
  tags             = local.common_tags
}

module "eks_irsa" {
  source = "../../modules/platform/eks_irsa"

  name_prefix                         = local.name_prefix
  private_subnet_ids                  = module.vpc.private_subnet_ids
  eks_cluster_sg_id                   = module.vpc.eks_cluster_sg_id
  eks_secrets_kms_key_arn             = module.kms.eks_secrets_key_arn
  logs_kms_key_arn                    = module.kms.cloudwatch_logs_key_arn
  neptune_cluster_resource_id         = module.neptune.cluster_resource_id
  neptune_kms_key_arn                 = module.kms.neptune_key_arn
  msk_cluster_arn                     = module.msk.cluster_arn
  msk_kms_key_arn                     = module.kms.msk_key_arn
  aurora_cluster_resource_id          = module.aurora.cluster_resource_id
  aurora_kms_key_arn                  = module.kms.aurora_key_arn
  evidence_lake_bucket_arn            = module.archive_s3_iceberg.evidence_lake_bucket_arn
  s3_kms_key_arn                      = module.kms.archive_s3_iceberg_key_arn
  glue_database_arn                   = module.archive_s3_iceberg.glue_database_arn
  gw_access_raw_table_arn             = module.archive_s3_iceberg.gw_access_raw_table_arn
  glue_kms_key_arn                    = module.kms.glue_catalog_key_arn
  opensearch_domain_arn               = module.opensearch.domain_arn
  opensearch_kms_key_arn              = module.kms.opensearch_key_arn
  secrets_kms_key_arn                 = module.kms.secrets_manager_key_arn
  github_app_secret_arn               = var.github_app_secret_arn
  remediation_pause_state_machine_arn = var.remediation_pause_state_machine_arn
  tags                                = local.common_tags
}

module "bedrock_egress" {
  source = "../../modules/platform/bedrock_egress"

  name_prefix                        = local.name_prefix
  vpc_id                             = module.vpc.vpc_id
  private_subnet_ids                 = module.vpc.private_subnet_ids
  model_assisted_extractor_sg_id     = module.vpc.model_assisted_extractor_sg_id
  model_assisted_extractor_role_arn  = module.eks_irsa.model_assisted_extractor_role_arn
  model_assisted_extractor_role_name = module.eks_irsa.model_assisted_extractor_role_name
  approved_bedrock_model_arns        = var.approved_bedrock_model_arns
  neptune_cluster_resource_id        = module.neptune.cluster_resource_id
  aurora_cluster_resource_id         = module.aurora.cluster_resource_id
  evidence_lake_bucket_arn           = module.archive_s3_iceberg.evidence_lake_bucket_arn
  msk_cluster_arn                    = module.msk.cluster_arn
  opensearch_domain_arn              = module.opensearch.domain_arn
  tags                               = local.common_tags
}
