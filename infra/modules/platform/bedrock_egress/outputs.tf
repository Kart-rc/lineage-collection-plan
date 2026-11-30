output "bedrock_vpc_endpoint_id" {
  description = "Bedrock Runtime interface VPC endpoint ID."
  value       = aws_vpc_endpoint.bedrock_runtime.id
}

output "bedrock_vpce_sg_id" {
  description = "Security group ID attached to the Bedrock Runtime VPC endpoint."
  value       = aws_security_group.bedrock_vpce.id
}
