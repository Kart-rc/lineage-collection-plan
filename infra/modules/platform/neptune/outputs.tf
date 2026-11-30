output "cluster_id" {
  description = "Neptune cluster identifier."
  value       = aws_neptune_cluster.this.cluster_identifier
}

output "cluster_arn" {
  description = "Neptune cluster ARN."
  value       = aws_neptune_cluster.this.arn
}

output "cluster_resource_id" {
  description = "Neptune cluster resource ID used for IAM neptune-db scoping."
  value       = aws_neptune_cluster.this.cluster_resource_id
}

output "writer_endpoint" {
  description = "Neptune writer Bolt endpoint."
  value       = aws_neptune_cluster.this.endpoint
}

output "reader_endpoint" {
  description = "Neptune reader Bolt endpoint."
  value       = aws_neptune_cluster.this.reader_endpoint
}
