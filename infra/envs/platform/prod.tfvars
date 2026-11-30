environment                         = "prod"
aws_region                          = "us-east-1"
vpc_cidr                            = "10.42.0.0/16"
availability_zones                  = ["us-east-1a", "us-east-1b", "us-east-1c"]
private_subnet_cidrs                = ["10.42.1.0/24", "10.42.2.0/24", "10.42.3.0/24"]
data_subnet_cidrs                   = ["10.42.11.0/24", "10.42.12.0/24", "10.42.13.0/24"]
kms_admin_role_arn                  = "arn:aws:iam::333344445555:role/PlatformKmsAdminRole"
lakeformation_admin_arn             = "arn:aws:iam::333344445555:role/PlatformDataLakeAdminRole"
opensearch_master_user_arn          = "arn:aws:iam::333344445555:role/PlatformSearchAdminRole"
github_app_secret_arn               = "arn:aws:secretsmanager:us-east-1:333344445555:secret:lineage-prod/github-app-key-AbCdEf"
remediation_pause_state_machine_arn = "arn:aws:states:us-east-1:333344445555:stateMachine:lineage-prod-remediation-pause"
approved_bedrock_model_arns = [
  "arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-3-5-sonnet-20241022-v2:0",
]
neptune_instance_class   = "db.r6g.xlarge"
msk_broker_instance_type = "kafka.m7g.xlarge"
aurora_instance_class    = "db.r6g.xlarge"
opensearch_instance_type = "r6g.xlarge.search"
