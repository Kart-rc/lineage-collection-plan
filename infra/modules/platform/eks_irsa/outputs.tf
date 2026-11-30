output "cluster_name" {
  description = "EKS cluster name."
  value       = aws_eks_cluster.this.name
}

output "cluster_endpoint" {
  description = "Private EKS API server endpoint."
  value       = aws_eks_cluster.this.endpoint
}

output "oidc_provider_arn" {
  description = "EKS OIDC provider ARN."
  value       = aws_iam_openid_connect_provider.eks.arn
}

output "service_role_arns" {
  description = "Map of platform service name to IRSA IAM role ARN."
  value       = { for k, v in aws_iam_role.service : k => v.arn }
}

output "service_role_names" {
  description = "Map of platform service name to IRSA IAM role name."
  value       = { for k, v in aws_iam_role.service : k => v.name }
}

output "model_assisted_extractor_role_arn" {
  description = "IRSA role ARN for model-assisted-extractor."
  value       = aws_iam_role.service["model-assisted-extractor"].arn
}

output "model_assisted_extractor_role_name" {
  description = "IRSA role name for model-assisted-extractor."
  value       = aws_iam_role.service["model-assisted-extractor"].name
}

output "ci_lineage_runner_role_arn" {
  description = "OIDC-federated IAM role ARN for CI lineage runners."
  value       = aws_iam_role.ci_lineage_runner.arn
}
