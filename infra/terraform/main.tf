terraform {
  required_version = ">= 1.4.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  backend "s3" {
    bucket         = "corporate-data-platform-tfstate"
    key            = "prod/intelligent-data-platform/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "terraform-lock-table"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Environment = var.environment
      Project     = "IntelligentDataPlatform"
      Owner       = "DataEngineering-Team"
      ManagedBy   = "Terraform"
    }
  }
}

# 1. VPC & Network Infrastructure
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.0"

  name = "${var.environment}-platform-vpc"
  cidr = var.vpc_cidr

  azs             = ["${var.aws_region}a", "${var.aws_region}b"]
  private_subnets = var.private_subnet_cidrs
  public_subnets  = var.public_subnet_cidrs

  enable_nat_gateway     = true
  single_nat_gateway     = var.environment != "production"
  one_nat_gateway_per_az = var.environment == "production"

  enable_dns_hostnames = true
  enable_dns_support   = true
}

# 2. S3 Storage Staging (Delta Lake Storage Core)
resource "aws_s3_bucket" "data_lake" {
  bucket        = "${var.environment}-intelligent-data-lake-bucket"
  force_destroy = var.environment != "production"
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake_encryption" {
  bucket = aws_s3_bucket.data_lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake_private_access" {
  bucket                  = aws_s3_bucket.data_lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# 3. AWS IAM Role for Snowflake Storage Integration (External Stage Access)
resource "aws_iam_role" "snowflake_storage_role" {
  name = "${var.environment}-snowflake-integration-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          AWS = var.snowflake_iam_arn
        }
        Action = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "sts:ExternalId" = var.snowflake_external_id
          }
        }
      }
    ]
  })
}

resource "aws_iam_policy" "snowflake_s3_policy" {
  name        = "${var.environment}-snowflake-s3-access-policy"
  description = "Provides Snowflake read/write credentials to the platform staging s3 bucket"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:GetObjectVersion",
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = "${aws_s3_bucket.data_lake.arn}/*"
      },
      {
        Effect = "Allow"
        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]
        Resource = aws_s3_bucket.data_lake.arn
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "snowflake_s3_attach" {
  role       = aws_iam_role.snowflake_storage_role.name
  policy_arn = aws_iam_policy.snowflake_s3_policy.arn
}

# 4. ECS Fargate Cluster hosting FastAPI Inference API and Streaming Processor
resource "aws_ecs_cluster" "platform_cluster" {
  name = "${var.environment}-data-platform-cluster"
}

resource "aws_ecs_task_definition" "api_task" {
  family                   = "${var.environment}-api-service"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "512"
  memory                   = "1024"

  container_definitions = jsonencode([
    {
      name      = "inference-api"
      image     = "${var.container_registry_url}/serving-api:latest"
      essential = true
      portMappings = [
        {
          containerPort = 8000
          hostPort      = 8000
        }
      ]
      environment = [
        { name = "MLFLOW_TRACKING_URI", value = "http://mlflow-server.platform:5000" },
        { name = "MLFLOW_MODEL_NAME", value = "TransactionAnomalyDetector" }
      ]
    }
  ])
}
