output "vpc_id" {
  description = "Platform VPC ID."
  value       = module.vpc.vpc_id
}

output "kms_key_arns" {
  description = "Customer-managed KMS key ARNs for every datastore and log sink."
  value       = module.kms.key_arns
}

output "neptune_cluster_id" {
  description = "Neptune cluster identifier."
  value       = module.neptune.cluster_id
}

output "neptune_writer_endpoint" {
  description = "Neptune writer Bolt endpoint."
  value       = module.neptune.writer_endpoint
}

output "neptune_reader_endpoint" {
  description = "Neptune reader Bolt endpoint."
  value       = module.neptune.reader_endpoint
}

output "msk_cluster_name" {
  description = "MSK cluster name."
  value       = module.msk.cluster_name
}

output "msk_cluster_arn" {
  description = "MSK cluster ARN."
  value       = module.msk.cluster_arn
}

output "msk_topics" {
  description = "Logical Kafka topics on MSK."
  value       = module.msk.topics
}

output "aurora_cluster_id" {
  description = "Aurora PostgreSQL cluster identifier."
  value       = module.aurora.cluster_id
}

output "evidence_lake_bucket_name" {
  description = "S3 raw evidence lake bucket name."
  value       = module.archive_s3_iceberg.evidence_lake_bucket_name
}

output "evidence_lake_bucket_arn" {
  description = "S3 raw evidence lake bucket ARN."
  value       = module.archive_s3_iceberg.evidence_lake_bucket_arn
}

output "firehose_delivery_stream_arn" {
  description = "Firehose delivery stream ARN for gateway access logs."
  value       = module.archive_s3_iceberg.firehose_delivery_stream_arn
}

output "opensearch_domain_name" {
  description = "OpenSearch domain name."
  value       = module.opensearch.domain_name
}

output "eks_cluster_name" {
  description = "EKS cluster name."
  value       = module.eks_irsa.cluster_name
}

output "eks_service_role_arns" {
  description = "Map of platform service name to IRSA IAM role ARN."
  value       = module.eks_irsa.service_role_arns
}

output "ci_lineage_runner_role_arn" {
  description = "OIDC-federated CI lineage runner role ARN."
  value       = module.eks_irsa.ci_lineage_runner_role_arn
}

output "bedrock_vpc_endpoint_id" {
  description = "Bedrock Runtime interface VPC endpoint ID."
  value       = module.bedrock_egress.bedrock_vpc_endpoint_id
}
