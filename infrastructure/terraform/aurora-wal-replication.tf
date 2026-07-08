# Aurora PostgreSQL WAL logical replication — required for Debezium CDC
# Without rds.logical_replication=1, Debezium cannot read the change data capture stream
# IMPORTANT: Changing this parameter requires a reboot of the Aurora cluster

resource "aws_rds_cluster_parameter_group" "payment_db_wal" {
  name        = "${var.environment}-payment-db-wal-params"
  family      = "aurora-postgresql15"
  description = "Payment platform Aurora parameters with WAL logical replication enabled"

  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot" # Requires cluster reboot — plan maintenance window
  }

  parameter {
    name         = "wal_sender_timeout"
    value        = "0" # Disable timeout for long-running replication
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "max_replication_slots"
    value        = "10"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "max_wal_senders"
    value        = "10"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "track_commit_timestamp"
    value        = "on"
    apply_method = "pending-reboot"
  }

  tags = merge(var.tags, { Component = "database-replication" })
}

# Associate with the Aurora cluster
# NOTE: This updates the parameter group on the existing Aurora cluster.
# Use `terraform import aws_rds_cluster.payment_db_wal_update <cluster-identifier>` if cluster
# was created outside this module, or reference it via a data source.
resource "aws_rds_cluster" "payment_db_wal_update" {
  # Reference existing cluster and update parameter group
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.payment_db_wal.name
  # (Other cluster config remains from main terraform — use data source or module)

  # Lifecycle: ignore all attributes except parameter group to avoid drift on shared cluster
  lifecycle {
    ignore_changes = [
      engine_version,
      master_password,
      availability_zones,
      backup_retention_period,
      preferred_backup_window,
      preferred_maintenance_window,
      vpc_security_group_ids,
      db_subnet_group_name,
      storage_encrypted,
      kms_key_id,
      enabled_cloudwatch_logs_exports,
      deletion_protection,
      skip_final_snapshot,
    ]
  }
}

# CloudWatch alarm: Debezium replication lag via WAL disk usage growth
# When Debezium falls behind, Aurora retains WAL segments — disk grows fast
resource "aws_cloudwatch_metric_alarm" "debezium_replication_lag" {
  alarm_name          = "${var.environment}-debezium-replication-lag"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "TransactionLogsDiskUsage"
  namespace           = "AWS/RDS"
  period              = "60"
  statistic           = "Average"
  threshold           = "5368709120" # 5GB — WAL growing, consumer not keeping up
  alarm_description   = "Aurora WAL disk growing — Debezium may be falling behind"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    DBClusterIdentifier = "${var.environment}-payment-db"
  }

  tags = merge(var.tags, { Component = "database-replication" })
}

# CloudWatch alarm: Replication slot lag (more direct measurement)
# pg_replication_slots.confirmed_flush_lsn vs pg_current_wal_lsn()
resource "aws_cloudwatch_metric_alarm" "debezium_slot_lag_bytes" {
  alarm_name          = "${var.environment}-debezium-slot-lag-bytes"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "3"
  metric_name         = "OldestReplicationSlotLag"
  namespace           = "AWS/RDS"
  period              = "60"
  statistic           = "Maximum"
  threshold           = "1073741824" # 1GB lag — Debezium significantly behind
  alarm_description   = "Debezium replication slot lag exceeds 1GB — immediate investigation required"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    DBClusterIdentifier = "${var.environment}-payment-db"
  }

  tags = merge(var.tags, { Component = "database-replication" })
}

# SNS notification for replication-related RDS events
resource "aws_db_event_subscription" "replication_events" {
  name      = "${var.environment}-replication-events"
  sns_topic = aws_sns_topic.alerts.arn

  source_type = "db-cluster"
  event_categories = [
    "failure",
    "maintenance",
    "notification",
  ]

  tags = var.tags
}

# CloudWatch dashboard for Debezium + Aurora WAL health
resource "aws_cloudwatch_dashboard" "debezium_health" {
  dashboard_name = "${var.environment}-debezium-health"

  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric"
        properties = {
          title  = "Aurora WAL Disk Usage"
          period = 60
          stat   = "Average"
          metrics = [
            ["AWS/RDS", "TransactionLogsDiskUsage",
            "DBClusterIdentifier", "${var.environment}-payment-db"]
          ]
          annotations = {
            horizontal = [{ value = 5368709120, label = "5GB Warning" }]
          }
        }
      },
      {
        type = "metric"
        properties = {
          title  = "Oldest Replication Slot Lag"
          period = 60
          stat   = "Maximum"
          metrics = [
            ["AWS/RDS", "OldestReplicationSlotLag",
            "DBClusterIdentifier", "${var.environment}-payment-db"]
          ]
          annotations = {
            horizontal = [{ value = 1073741824, label = "1GB Critical" }]
          }
        }
      }
    ]
  })
}

# IAM: Debezium needs RDS IAM auth (if using IAM authentication)
resource "aws_iam_policy" "debezium_rds_connect" {
  name        = "${var.environment}-debezium-rds-connect"
  description = "Allow Debezium to connect to Aurora PostgreSQL via IAM authentication"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["rds-db:connect"]
        Resource = "arn:aws:rds-db:${var.aws_region}:${data.aws_caller_identity.current.account_id}:dbuser:${var.environment}-payment-db/debezium_replication_user"
      }
    ]
  })

  tags = var.tags
}

# Variables used in this file (declare in variables.tf if not already present)
variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
}

variable "tags" {
  description = "Common tags applied to all resources"
  type        = map(string)
  default     = {}
}

variable "aws_region" {
  description = "Primary AWS region"
  type        = string
  default     = "us-east-1"
}

# Data source for current AWS account ID
data "aws_caller_identity" "current" {}
