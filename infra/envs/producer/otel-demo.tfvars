producer_name                     = "otel-demo"
environment                       = "dev"
aws_region                        = "us-east-1"
platform_account_id               = "111122223333"
platform_firehose_destination_arn = "arn:aws:firehose:us-east-1:111122223333:deliverystream/lineage-dev-gw-access-raw"
platform_msk_cluster_arn          = "arn:aws:kafka:us-east-1:111122223333:cluster/lineage-dev-msk/00000000-0000-0000-0000-000000000001-1"
platform_evidence_lake_bucket_arn = "arn:aws:s3:::lineage-dev-evidence-lake"
platform_otlp_endpoint            = "https://vpce-lineage-otlp.internal.lineage.dev:4318"
log_group_names = [
  "/aws/eks/otel-demo-dev/frontend-proxy",
  "/aws/apigateway/otel-demo-dev",
]
producer_oidc_provider_arn       = "arn:aws:iam::444455556666:oidc-provider/oidc.eks.us-east-1.amazonaws.com/id/EXAMPLEPRODUCEROIDC"
producer_oidc_issuer_url         = "https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLEPRODUCEROIDC"
producer_service_account_subject = "system:serviceaccount:otel-demo:openlineage-producer"
