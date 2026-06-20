# Fintech Payment Orchestration Platform — AWS Infrastructure
# Terraform 1.7+ with AWS Provider 5.x
# 
# Architecture: Multi-AZ, Multi-Region capable
# Primary: us-east-1 | DR: us-west-2

terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.40"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.27"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.13"
    }
  }
  backend "s3" {
    bucket         = "payment-platform-terraform-state"
    key            = "infrastructure/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "payment-platform-terraform-lock"
    kms_key_id     = "alias/terraform-state-key"
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "payment-orchestration-platform"
      ManagedBy   = "terraform"
      Environment = var.environment
      CostCenter  = "engineering"
    }
  }
}

# ============================================================
# VPC — Multi-AZ with public, private, and isolated subnets
# ============================================================
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.7"

  name = "${var.project_name}-${var.environment}-vpc"
  cidr = var.vpc_cidr

  azs             = ["${var.aws_region}a", "${var.aws_region}b", "${var.aws_region}c"]
  private_subnets = var.private_subnet_cidrs
  public_subnets  = var.public_subnet_cidrs
  # Isolated subnets for databases — no route to internet
  intra_subnets   = var.database_subnet_cidrs

  enable_nat_gateway   = true
  single_nat_gateway   = var.environment == "dev" ? true : false  # Save cost in dev
  enable_dns_hostnames = true
  enable_dns_support   = true

  # VPC Flow Logs for security auditing
  enable_flow_log                      = true
  create_flow_log_cloudwatch_log_group = true
  create_flow_log_cloudwatch_iam_role  = true
  flow_log_max_aggregation_interval    = 60

  # Kubernetes-required tags on subnets
  private_subnet_tags = {
    "kubernetes.io/cluster/${var.project_name}-${var.environment}" = "shared"
    "kubernetes.io/role/internal-elb"                              = "1"
  }
  public_subnet_tags = {
    "kubernetes.io/cluster/${var.project_name}-${var.environment}" = "shared"
    "kubernetes.io/role/elb"                                       = "1"
  }
}

# ============================================================
# EKS Cluster
# ============================================================
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.8"

  cluster_name    = "${var.project_name}-${var.environment}"
  cluster_version = "1.29"

  cluster_endpoint_public_access       = true
  cluster_endpoint_public_access_cidrs = var.allowed_cidr_blocks

  vpc_id     = module.vpc.vpc_id
  subnet_ids = module.vpc.private_subnets

  # EKS Add-ons (managed by AWS)
  cluster_addons = {
    coredns = {
      most_recent = true
    }
    kube-proxy = {
      most_recent = true
    }
    vpc-cni = {
      most_recent = true
    }
    aws-ebs-csi-driver = {
      most_recent = true
    }
  }

  # Node groups
  eks_managed_node_groups = {
    # Core services: payment, merchant, api-gateway
    core_services = {
      name           = "core-services"
      instance_types = ["m5.2xlarge"]
      capacity_type  = "ON_DEMAND"   # Critical: no spot for payment processing
      min_size       = 3
      max_size       = 30
      desired_size   = 6
      disk_size      = 50
      labels = {
        workload = "core-services"
      }
      taints = []
    }

    # Background services: settlement, reconciliation, notification
    background_services = {
      name           = "background-services"
      instance_types = ["m5.xlarge", "m5a.xlarge"]
      capacity_type  = "SPOT"       # Cost optimization for non-critical workloads
      min_size       = 2
      max_size       = 20
      desired_size   = 4
      labels = {
        workload = "background-services"
      }
      taints = [{
        key    = "workload"
        value  = "background"
        effect = "NO_SCHEDULE"
      }]
    }

    # AI/ML workloads: ai-ops-service
    ai_services = {
      name           = "ai-services"
      instance_types = ["c5.2xlarge"]   # Compute-optimized for inference
      capacity_type  = "SPOT"
      min_size       = 0
      max_size       = 5
      desired_size   = 1
      labels = {
        workload = "ai-services"
      }
    }
  }

  # Karpenter for dynamic node provisioning
  manage_aws_auth_configmap = true
}

# ============================================================
# Aurora PostgreSQL (per service database)
# ============================================================
module "aurora_payment" {
  source  = "terraform-aws-modules/rds-aurora/aws"
  version = "~> 9.3"

  name              = "${var.project_name}-${var.environment}-payment"
  engine            = "aurora-postgresql"
  engine_version    = "16.2"
  instance_class    = var.environment == "prod" ? "db.r6g.4xlarge" : "db.t4g.medium"
  instances = {
    primary = {}
    replica-1 = { instance_class = var.environment == "prod" ? "db.r6g.4xlarge" : null }
    replica-2 = { instance_class = var.environment == "prod" ? "db.r6g.2xlarge" : null }
  }

  vpc_id               = module.vpc.vpc_id
  db_subnet_group_name = module.vpc.database_subnet_group_name

  storage_encrypted = true
  kms_key_id        = aws_kms_key.rds.arn

  # Performance Insights for query analysis
  performance_insights_enabled          = true
  performance_insights_retention_period = 7

  # Automated backups
  backup_retention_period = 30
  preferred_backup_window = "03:00-04:00"

  database_name   = "payment_db"
  master_username = "payment_admin"
  master_password = var.payment_db_password

  deletion_protection = var.environment == "prod"

  tags = {
    Service = "payment-service"
  }
}

# ============================================================
# ElastiCache Redis Cluster (Redis 7.x)
# ============================================================
resource "aws_elasticache_replication_group" "redis" {
  replication_group_id       = "${var.project_name}-${var.environment}-redis"
  description                = "Redis cluster for rate limiting, caching, idempotency"
  node_type                  = var.environment == "prod" ? "cache.r6g.large" : "cache.t4g.small"
  port                       = 6379
  num_cache_clusters         = var.environment == "prod" ? 3 : 1
  automatic_failover_enabled = var.environment == "prod"
  multi_az_enabled           = var.environment == "prod"
  
  engine_version            = "7.1"
  parameter_group_name      = "default.redis7"
  subnet_group_name         = aws_elasticache_subnet_group.redis.name
  security_group_ids        = [aws_security_group.redis.id]

  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  auth_token                 = var.redis_auth_token
  auth_token_update_strategy = "ROTATE"

  log_delivery_configuration {
    destination      = aws_cloudwatch_log_group.redis.name
    destination_type = "cloudwatch-logs"
    log_format       = "json"
    log_type         = "slow-log"
  }
}

# ============================================================
# MSK Kafka Cluster
# ============================================================
resource "aws_msk_cluster" "kafka" {
  cluster_name           = "${var.project_name}-${var.environment}"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = var.environment == "prod" ? 6 : 3   # 2 per AZ in prod

  broker_node_group_info {
    instance_type   = var.environment == "prod" ? "kafka.m5.2xlarge" : "kafka.t3.small"
    client_subnets  = module.vpc.private_subnets
    security_groups = [aws_security_group.kafka.id]
    storage_info {
      ebs_storage_info {
        volume_size = var.environment == "prod" ? 1000 : 100  # GB per broker
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
    encryption_at_rest_kms_key_arn = aws_kms_key.kafka.arn
  }

  configuration_info {
    arn      = aws_msk_configuration.kafka.arn
    revision = 1
  }

  open_monitoring {
    prometheus {
      jmx_exporter  { enabled_in_broker = true }
      node_exporter { enabled_in_broker = true }
    }
  }
}

resource "aws_msk_configuration" "kafka" {
  kafka_versions = ["3.6.0"]
  name           = "${var.project_name}-${var.environment}-config"

  server_properties = <<-PROPS
    auto.create.topics.enable=false
    num.partitions=30
    default.replication.factor=3
    min.insync.replicas=2
    log.retention.hours=8760
    compression.type=lz4
    message.max.bytes=10485760
  PROPS
}

# ============================================================
# KMS Keys for encryption
# ============================================================
resource "aws_kms_key" "rds" {
  description             = "KMS key for RDS encryption"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_kms_key" "kafka" {
  description             = "KMS key for MSK encryption"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

# ============================================================
# Secrets Manager
# ============================================================
resource "aws_secretsmanager_secret" "payment_db_credentials" {
  name                    = "${var.project_name}/${var.environment}/payment-db"
  recovery_window_in_days = 30
  kms_key_id              = aws_kms_key.rds.arn
}

resource "aws_secretsmanager_secret_version" "payment_db_credentials" {
  secret_id = aws_secretsmanager_secret.payment_db_credentials.id
  secret_string = jsonencode({
    username = "payment_admin"
    password = var.payment_db_password
    host     = module.aurora_payment.cluster_endpoint
    port     = 5432
    database = "payment_db"
  })
}
