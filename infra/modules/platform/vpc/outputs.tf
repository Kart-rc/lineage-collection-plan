output "vpc_id" {
  description = "Platform VPC ID."
  value       = aws_vpc.this.id
}

output "vpc_cidr" {
  description = "Platform VPC CIDR block."
  value       = aws_vpc.this.cidr_block
}

output "private_subnet_ids" {
  description = "Private compute subnet IDs."
  value       = aws_subnet.private[*].id
}

output "data_subnet_ids" {
  description = "Isolated data subnet IDs."
  value       = aws_subnet.data[*].id
}

output "eks_cluster_sg_id" {
  description = "EKS control plane security group ID."
  value       = aws_security_group.eks_cluster.id
}

output "eks_services_sg_id" {
  description = "EKS services security group ID."
  value       = aws_security_group.eks_services.id
}

output "model_assisted_extractor_sg_id" {
  description = "Isolated security group ID for model-assisted-extractor."
  value       = aws_security_group.model_assisted_extractor.id
}

output "neptune_sg_id" {
  description = "Neptune security group ID."
  value       = aws_security_group.neptune.id
}

output "msk_sg_id" {
  description = "MSK security group ID."
  value       = aws_security_group.msk.id
}

output "aurora_sg_id" {
  description = "Aurora PostgreSQL security group ID."
  value       = aws_security_group.aurora.id
}

output "opensearch_sg_id" {
  description = "OpenSearch security group ID."
  value       = aws_security_group.opensearch.id
}

output "vpc_endpoints_sg_id" {
  description = "Interface VPC endpoints security group ID."
  value       = aws_security_group.vpc_endpoints.id
}

output "s3_vpc_endpoint_id" {
  description = "Gateway S3 VPC endpoint ID."
  value       = aws_vpc_endpoint.s3.id
}

output "interface_vpc_endpoint_ids" {
  description = "Map of service name to interface VPC endpoint ID."
  value       = { for k, v in aws_vpc_endpoint.interface : k => v.id }
}
