# MSK Cross-Region Disaster Recovery
# Primary cluster: us-east-1 (defined in kafka.tf)
# DR cluster:      us-west-2 (defined here)
# Replication:     MSK Replicator — fully managed cross-region topic mirroring

# ─────────────────────────────────────────────────────────────────────────────
# Provider alias for DR region
# ─────────────────────────────────────────────────────────────────────────────

provider "aws" {
  alias  = "dr"
  region = "us-west-2"
}

# ─────────────────────────────────────────────────────────────────────────────
# Networking — DR VPC and subnets (reference existing or create)
# ─────────────────────────────────────────────────────────────────────────────

data "aws_vpc" "dr" {
  provider = aws.dr
  tags = {
    Name        = "${var.environment}-dr-vpc"
    Environment = var.environment
  }
}

data "aws_subnets" "dr_private" {
  provider = aws.dr
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.dr.id]
  }
  tags = {
    Tier = "private"
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# Security Group for DR MSK cluster
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_security_group" "dr_msk" {
  provider    = aws.dr
  name        = "${var.environment}-payment-kafka-dr-sg"
  description = "Security group for MSK DR cluster in us-west-2"
  vpc_id      = data.aws_vpc.dr.id

  ingress {
    description = "Kafka TLS from VPC"
    from_port   = 9094
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.dr.cidr_block]
  }

  ingress {
    description = "MSK Replicator cross-region replication"
    from_port   = 9092
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"] # MSK Replicator uses managed IPs; tighten with VPC peering
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = merge(var.tags, {
    Name   = "${var.environment}-payment-kafka-dr-sg"
    Region = "us-west-2"
  })
}

# ─────────────────────────────────────────────────────────────────────────────
# KMS key for DR MSK cluster at-rest encryption
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_kms_key" "dr_msk" {
  provider                = aws.dr
  description             = "CMK for MSK DR cluster encryption at rest — ${var.environment}"
  deletion_window_in_days = 30
  enable_key_rotation     = true

  tags = merge(var.tags, {
    Name   = "${var.environment}-payment-kafka-dr-key"
    Region = "us-west-2"
  })
}

resource "aws_kms_alias" "dr_msk" {
  provider      = aws.dr
  name          = "alias/${var.environment}-payment-kafka-dr"
  target_key_id = aws_kms_key.dr_msk.key_id
}

# ─────────────────────────────────────────────────────────────────────────────
# MSK DR Cluster — us-west-2
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_msk_cluster" "dr_cluster" {
  provider       = aws.dr
  cluster_name   = "${var.environment}-payment-kafka-dr"
  kafka_version  = "3.6.0"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type  = "kafka.m5.large"
    client_subnets = slice(data.aws_subnets.dr_private.ids, 0, 3) # One per AZ
    storage_info {
      ebs_storage_info {
        volume_size = 500 # GB per broker
      }
    }
    security_groups = [aws_security_group.dr_msk.id]
    az_distribution = "DEFAULT" # Spread across all 3 AZs
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"        # Encrypt in transit for clients
      in_cluster    = true         # Encrypt inter-broker traffic
    }
    encryption_at_rest {
      data_volume_kms_key_id = aws_kms_key.dr_msk.arn
    }
  }

  client_authentication {
    sasl {
      iam = true # IAM auth for MSK Replicator
    }
    tls {
      certificate_authority_arns = []
    }
  }

  enhanced_monitoring = "PER_TOPIC_PER_BROKER"

  open_monitoring {
    prometheus {
      jmx_exporter {
        enabled_in_broker = true
      }
      node_exporter {
        enabled_in_broker = true
      }
    }
  }

  broker_logs {
    cloudwatch_logs {
      enabled   = true
      log_group = "/aws/msk/${var.environment}-payment-kafka-dr"
    }
    s3 {
      enabled = true
      bucket  = aws_s3_bucket.msk_dr_logs.id
      prefix  = "kafka-dr-logs/"
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.dr_cluster.arn
    revision = aws_msk_configuration.dr_cluster.latest_revision
  }

  tags = merge(var.tags, {
    Name      = "${var.environment}-payment-kafka-dr"
    Region    = "us-west-2"
    Role      = "disaster-recovery"
    Component = "messaging"
  })
}

# MSK broker configuration for DR cluster
resource "aws_msk_configuration" "dr_cluster" {
  provider       = aws.dr
  name           = "${var.environment}-payment-kafka-dr-config"
  kafka_versions = ["3.6.0"]
  description    = "Kafka broker configuration for DR cluster"

  server_properties = <<-EOT
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    num.partitions=12
    log.retention.hours=168
    log.retention.bytes=107374182400
    compression.type=lz4
    message.max.bytes=1048588
    replica.fetch.max.bytes=1048576
    num.replica.fetchers=4
    unclean.leader.election.enable=false
    offsets.topic.replication.factor=3
    transaction.state.log.replication.factor=3
    transaction.state.log.min.isr=2
  EOT
}

# S3 bucket for MSK DR broker logs
resource "aws_s3_bucket" "msk_dr_logs" {
  provider = aws.dr
  bucket   = "${var.environment}-payment-kafka-dr-logs-${data.aws_caller_identity.current.account_id}"

  tags = merge(var.tags, {
    Name   = "${var.environment}-payment-kafka-dr-logs"
    Region = "us-west-2"
  })
}

resource "aws_s3_bucket_lifecycle_configuration" "msk_dr_logs" {
  provider = aws.dr
  bucket   = aws_s3_bucket.msk_dr_logs.id

  rule {
    id     = "expire-old-logs"
    status = "Enabled"
    expiration {
      days = 30
    }
    filter {
      prefix = "kafka-dr-logs/"
    }
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# IAM Role for MSK Replicator
# ─────────────────────────────────────────────────────────────────────────────

data "aws_iam_policy_document" "msk_replicator_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kafka.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "msk_replicator" {
  name               = "${var.environment}-msk-cross-region-replicator"
  assume_role_policy = data.aws_iam_policy_document.msk_replicator_assume_role.json
  description        = "IAM role for MSK Replicator — cross-region payment topic replication"

  tags = merge(var.tags, { Component = "messaging-dr" })
}

data "aws_iam_policy_document" "msk_replicator_policy" {
  # Permissions on the SOURCE cluster (us-east-1)
  statement {
    sid    = "SourceClusterKafkaAccess"
    effect = "Allow"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:AlterCluster",
      "kafka-cluster:DescribeCluster",
    ]
    resources = [data.aws_msk_cluster.primary.arn]
  }

  statement {
    sid    = "SourceTopicRead"
    effect = "Allow"
    actions = [
      "kafka-cluster:ReadData",
      "kafka-cluster:DescribeTopic",
    ]
    resources = ["${data.aws_msk_cluster.primary.arn}/topic/*"]
  }

  statement {
    sid    = "SourceConsumerGroupRead"
    effect = "Allow"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = ["${data.aws_msk_cluster.primary.arn}/group/*"]
  }

  # Permissions on the TARGET cluster (us-west-2)
  statement {
    sid    = "TargetClusterKafkaAccess"
    effect = "Allow"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:AlterCluster",
      "kafka-cluster:DescribeCluster",
    ]
    resources = [aws_msk_cluster.dr_cluster.arn]
  }

  statement {
    sid    = "TargetTopicWrite"
    effect = "Allow"
    actions = [
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData",
      "kafka-cluster:CreateTopic",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:AlterTopic",
    ]
    resources = ["${aws_msk_cluster.dr_cluster.arn}/topic/*"]
  }

  statement {
    sid    = "TargetConsumerGroupWrite"
    effect = "Allow"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = ["${aws_msk_cluster.dr_cluster.arn}/group/*"]
  }

  # MSK Replicator service-level permissions
  statement {
    sid    = "MSKReplicatorDescribe"
    effect = "Allow"
    actions = [
      "kafka:DescribeCluster",
      "kafka:DescribeClusterV2",
      "kafka:GetBootstrapBrokers",
    ]
    resources = [
      data.aws_msk_cluster.primary.arn,
      aws_msk_cluster.dr_cluster.arn,
    ]
  }
}

resource "aws_iam_policy" "msk_replicator" {
  name        = "${var.environment}-msk-replicator-policy"
  description = "Policy for MSK cross-region replicator"
  policy      = data.aws_iam_policy_document.msk_replicator_policy.json

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "msk_replicator" {
  role       = aws_iam_role.msk_replicator.name
  policy_arn = aws_iam_policy.msk_replicator.arn
}

# ─────────────────────────────────────────────────────────────────────────────
# Reference to primary MSK cluster (us-east-1) — created in kafka.tf
# ─────────────────────────────────────────────────────────────────────────────

data "aws_msk_cluster" "primary" {
  cluster_name = "${var.environment}-payment-kafka"
}

# ─────────────────────────────────────────────────────────────────────────────
# MSK Replicator — cross-region topic and consumer group replication
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_msk_replicator" "cross_region" {
  replicator_name = "${var.environment}-payment-dr-replicator"
  description     = "Cross-region replication of payment topics from us-east-1 to us-west-2"

  service_execution_role_arn = aws_iam_role.msk_replicator.arn

  kafka_cluster {
    # Source: primary cluster in us-east-1
    amazon_msk_cluster {
      msk_cluster_arn = data.aws_msk_cluster.primary.arn
    }
    vpc_config {
      subnet_ids         = data.aws_subnets.primary_private.ids
      security_groups_ids = [data.aws_security_group.primary_msk.id]
    }
  }

  kafka_cluster {
    # Target: DR cluster in us-west-2
    amazon_msk_cluster {
      msk_cluster_arn = aws_msk_cluster.dr_cluster.arn
    }
    vpc_config {
      subnet_ids          = data.aws_subnets.dr_private.ids
      security_groups_ids = [aws_security_group.dr_msk.id]
    }
  }

  replication_info_list {
    source_kafka_cluster_arn = data.aws_msk_cluster.primary.arn
    target_kafka_cluster_arn = aws_msk_cluster.dr_cluster.arn

    topic_replication {
      topics_to_replicate = [
        "payment.events",
        "payment.captured",
        "payment.failed",
        "settlement.batch.created",
        "notifications.send",
        "audit.events",
        "*.dlq",
      ]
      topics_to_exclude                      = []
      copy_topic_configurations              = true
      detect_and_copy_new_topics             = true
      copy_access_control_lists_for_brokers  = false
    }

    consumer_group_replication {
      consumer_groups_to_replicate = [
        "settlement-service",
        "notification-service",
        "audit-service",
        "reconciliation-service",
      ]
      consumer_groups_to_exclude        = []
      synchronise_consumer_group_offsets = true
      detect_and_copy_new_consumer_groups = true
    }

    starting_position {
      type = "LATEST" # Only replicate new messages; DR is for failover, not full replay
    }
  }

  tags = merge(var.tags, {
    Name      = "${var.environment}-payment-dr-replicator"
    Component = "messaging-dr"
  })
}

# ─────────────────────────────────────────────────────────────────────────────
# Data sources for primary region networking (used by MSK Replicator VPC config)
# ─────────────────────────────────────────────────────────────────────────────

data "aws_subnets" "primary_private" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.primary.id]
  }
  tags = {
    Tier = "private"
  }
}

data "aws_vpc" "primary" {
  tags = {
    Name        = "${var.environment}-vpc"
    Environment = var.environment
  }
}

data "aws_security_group" "primary_msk" {
  name   = "${var.environment}-payment-kafka-sg"
  vpc_id = data.aws_vpc.primary.id
}

# ─────────────────────────────────────────────────────────────────────────────
# CloudWatch Alarms — DR Replication Health
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "msk_replication_lag" {
  alarm_name          = "${var.environment}-msk-dr-replication-lag"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "3"
  metric_name         = "ReplicationLatency"
  namespace           = "AWS/Kafka"
  period              = "60"
  statistic           = "Maximum"
  threshold           = "5000" # 5 seconds lag — investigate if exceeded
  alarm_description   = "MSK cross-region replication lag exceeds 5 seconds"
  alarm_actions       = [aws_sns_topic.dr_alerts.arn]
  ok_actions          = [aws_sns_topic.dr_alerts.arn]
  treat_missing_data  = "breaching" # Missing metrics = replicator down

  dimensions = {
    ReplicatorName = aws_msk_replicator.cross_region.replicator_name
  }

  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "msk_replicator_failure" {
  alarm_name          = "${var.environment}-msk-dr-replicator-failure"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "1"
  metric_name         = "ReplicationBytesOutOfSourcePerSec"
  namespace           = "AWS/Kafka"
  period              = "300"
  statistic           = "Sum"
  threshold           = "0"
  alarm_description   = "MSK Replicator has stopped sending bytes — replication may have stopped"
  alarm_actions       = [aws_sns_topic.dr_alerts.arn]
  treat_missing_data  = "breaching"

  dimensions = {
    ReplicatorName = aws_msk_replicator.cross_region.replicator_name
  }

  tags = var.tags
}

# SNS topic for DR alerts in the primary region
resource "aws_sns_topic" "dr_alerts" {
  name = "${var.environment}-payment-dr-alerts"
  tags = merge(var.tags, { Component = "alerting-dr" })
}

# ─────────────────────────────────────────────────────────────────────────────
# Outputs
# ─────────────────────────────────────────────────────────────────────────────

output "dr_msk_cluster_arn" {
  description = "ARN of the MSK DR cluster in us-west-2"
  value       = aws_msk_cluster.dr_cluster.arn
}

output "dr_msk_bootstrap_brokers_tls" {
  description = "TLS bootstrap brokers for the MSK DR cluster"
  value       = aws_msk_cluster.dr_cluster.bootstrap_brokers_tls
  sensitive   = true
}

output "msk_replicator_arn" {
  description = "ARN of the MSK cross-region replicator"
  value       = aws_msk_replicator.cross_region.arn
}
