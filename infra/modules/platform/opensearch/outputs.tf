output "domain_name" {
  description = "OpenSearch domain name."
  value       = aws_opensearch_domain.this.domain_name
}

output "domain_arn" {
  description = "OpenSearch domain ARN."
  value       = aws_opensearch_domain.this.arn
}

output "endpoint" {
  description = "OpenSearch VPC endpoint."
  value       = aws_opensearch_domain.this.endpoint
}
