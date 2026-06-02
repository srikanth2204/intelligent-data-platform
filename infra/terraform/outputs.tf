output "vpc_id" {
  value       = module.vpc.vpc_id
  description = "Created VPC platform unique ID"
}

output "data_lake_bucket_arn" {
  value       = aws_s3_bucket.data_lake.arn
  description = "Core Delta Lake S3 Staging bucket ARN"
}

output "snowflake_integration_role_arn" {
  value       = aws_iam_role.snowflake_storage_role.arn
  description = "Target IAM Role ARN mapping storage integration credentials for Snowflake database setup"
}

output "ecs_cluster_name" {
  value       = aws_ecs_cluster.platform_cluster.name
  description = "Created AWS ECS cluster name"
}
