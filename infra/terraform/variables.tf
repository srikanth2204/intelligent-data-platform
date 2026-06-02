variable "aws_region" {
  type        = string
  description = "Target deployment AWS region"
  default     = "us-east-1"
}

variable "environment" {
  type        = string
  description = "Target lifecycle environment state"
  default     = "production"
}

variable "vpc_cidr" {
  type        = string
  description = "VPC IP block range allocation"
  default     = "10.0.0.0/16"
}

variable "private_subnet_cidrs" {
  type        = list(string)
  description = "Private Subnets allocation"
  default     = ["10.0.1.0/24", "10.0.2.0/24"]
}

variable "public_subnet_cidrs" {
  type        = list(string)
  description = "Public ingress subnets allocation"
  default     = ["10.0.101.0/24", "10.0.102.0/24"]
}

variable "snowflake_iam_arn" {
  type        = string
  description = "Snowflake AWS integration identity IAM ARN"
  default     = "arn:aws:iam::123456789012:user/snowflake-service-user"
}

variable "snowflake_external_id" {
  type        = string
  description = "External ID requirement parameter matching Snowflake storage configuration"
  default     = "SF_EXT_ID_12345_AA"
}

variable "container_registry_url" {
  type        = string
  description = "ECR registry URI pointer hosting docker artifacts"
  default     = "123456789012.dkr.ecr.us-east-1.amazonaws.com"
}
