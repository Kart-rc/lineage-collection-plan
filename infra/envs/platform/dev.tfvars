environment                         = "dev"
aws_region                          = "us-east-1"
vpc_cidr                            = "10.40.0.0/16"
availability_zones                  = ["us-east-1a", "us-east-1b", "us-east-1c"]
private_subnet_cidrs                = ["10.40.1.0/24", "10.40.2.0/24", "10.40.3.0/24"]
data_subnet_cidrs                   = ["10.40.11.0/24", "10.40.12.0/24", "10.40.13.0/24"]
kms_admin_role_arn                  = "arn:aws:iam::111122223333:role/PlatformKmsAdminRole"
lakeformation_admin_arn             = "arn:aws:iam::111122223333:role/PlatformDataLakeAdminRole"
opensearch_master_user_arn          = "arn:aws:iam::111122223333:role/PlatformSearchAdminRole"
github_app_secret_arn               = "arn:aws:secretsmanager:us-east-1:111122223333:secret:lineage-dev/github-app-key-AbCdEf"
remediation_pause_state_machine_arn = "arn:aws:states:us-east-1:111122223333:stateMachine:lineage-dev-remediation-pause"
approved_bedrock_model_arns = [
  "arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-3-5-sonnet-20241022-v2:0",
]
neptune_instance_class   = "db.r6g.large"
msk_broker_instance_type = "kafka.m7g.large"
aurora_instance_class    = "db.r6g.large"
opensearch_instance_type = "r6g.large.search"
