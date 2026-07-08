# ElastiCache Global Datastore for cross-region Redis replication
# Provides < 1 second RPO for Redis data (circuit breaker states, idempotency keys, rate limits)
# During region failover: consumers switch to DR Redis endpoint — no data re-seeding needed

resource "aws_elasticache_global_replication_group" "payment_redis_global" {
  global_replication_group_id_suffix = "payment-platform"
  primary_replication_group_id       = "${var.environment}-payment-redis" # Existing primary cluster

  # Note: The primary cluster must already exist. This makes it the global primary.
  # After this resource is created, the DR replica below joins the global group.
}

resource "aws_elasticache_replication_group" "dr_redis" {
  provider = aws.dr # us-west-2

  replication_group_id        = "${var.environment}-payment-redis-dr"
  description                 = "Payment platform Redis DR replica (us-west-2)"
  global_replication_group_id = aws_elasticache_global_replication_group.payment_redis_global.global_replication_group_id

  # DR region configuration
  node_type                  = "cache.r6g.large"
  num_cache_clusters         = 2
  automatic_failover_enabled = true
  multi_az_enabled           = true

  # Security
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  auth_token                 = var.redis_auth_token

  subnet_group_name  = aws_elasticache_subnet_group.dr_redis.name
  security_group_ids = [aws_security_group.dr_redis.id]

  tags = merge(var.tags, {
    Region    = "us-west-2"
    Role      = "disaster-recovery"
    Component = "cache"
  })
}

# Subnet group for DR Redis in us-west-2
resource "aws_elasticache_subnet_group" "dr_redis" {
  provider   = aws.dr
  name       = "${var.environment}-payment-redis-dr-subnets"
  subnet_ids = data.aws_subnets.dr_private.ids

  tags = merge(var.tags, {
    Region = "us-west-2"
    Role   = "disaster-recovery"
  })
}

# Security group for DR Redis in us-west-2
resource "aws_security_group" "dr_redis" {
  provider    = aws.dr
  name        = "${var.environment}-payment-redis-dr-sg"
  description = "Security group for ElastiCache DR Redis in us-west-2"
  vpc_id      = data.aws_vpc.dr.id

  ingress {
    description = "Redis from DR VPC"
    from_port   = 6379
    to_port     = 6379
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.dr.cidr_block]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = merge(var.tags, {
    Name   = "${var.environment}-payment-redis-dr-sg"
    Region = "us-west-2"
  })
}

# CloudWatch alarm for replication lag
resource "aws_cloudwatch_metric_alarm" "redis_replication_lag" {
  provider            = aws.dr
  alarm_name          = "${var.environment}-redis-dr-replication-lag"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "3"
  metric_name         = "GlobalDatastoreReplicationLag"
  namespace           = "AWS/ElastiCache"
  period              = "60"
  statistic           = "Average"
  threshold           = "1000" # 1 second lag — alert if exceeds
  alarm_description   = "Redis Global Datastore replication lag exceeds 1 second"
  alarm_actions       = [aws_sns_topic.dr_alerts.arn]
  ok_actions          = [aws_sns_topic.dr_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    GlobalReplicationGroupId = aws_elasticache_global_replication_group.payment_redis_global.id
    ReplicationGroupId       = aws_elasticache_replication_group.dr_redis.id
  }

  tags = var.tags
}

# CloudWatch alarm: DR Redis connection failures
resource "aws_cloudwatch_metric_alarm" "dr_redis_connections" {
  provider            = aws.dr
  alarm_name          = "${var.environment}-redis-dr-connection-failures"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "CurrConnections"
  namespace           = "AWS/ElastiCache"
  period              = "60"
  statistic           = "Sum"
  threshold           = "1"
  alarm_description   = "DR Redis has no active connections — possible cluster failure"
  alarm_actions       = [aws_sns_topic.dr_alerts.arn]
  treat_missing_data  = "breaching"

  dimensions = {
    ReplicationGroupId = aws_elasticache_replication_group.dr_redis.id
  }

  tags = var.tags
}

# CloudWatch alarm: DR Redis memory usage
resource "aws_cloudwatch_metric_alarm" "dr_redis_memory" {
  provider            = aws.dr
  alarm_name          = "${var.environment}-redis-dr-memory-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "DatabaseMemoryUsagePercentage"
  namespace           = "AWS/ElastiCache"
  period              = "300"
  statistic           = "Average"
  threshold           = "80"
  alarm_description   = "DR Redis memory usage exceeds 80% — consider scaling up"
  alarm_actions       = [aws_sns_topic.dr_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    ReplicationGroupId = aws_elasticache_replication_group.dr_redis.id
  }

  tags = var.tags
}

# SSM Parameter: DR Redis endpoint (so services can discover it at failover)
resource "aws_ssm_parameter" "dr_redis_endpoint" {
  provider    = aws.dr
  name        = "/${var.environment}/payment-platform/redis/dr-endpoint"
  type        = "SecureString"
  value       = aws_elasticache_replication_group.dr_redis.primary_endpoint_address
  description = "DR Redis primary endpoint — use during us-east-1 outage"

  tags = merge(var.tags, {
    Region = "us-west-2"
    Role   = "disaster-recovery"
  })
}

# ─────────────────────────────────────────────────────────────────────────────
# Variables specific to Redis DR
# ─────────────────────────────────────────────────────────────────────────────

variable "redis_auth_token" {
  description = "AUTH token for ElastiCache Redis (transit encryption)"
  type        = string
  sensitive   = true
}

# ─────────────────────────────────────────────────────────────────────────────
# Outputs
# ─────────────────────────────────────────────────────────────────────────────

output "dr_redis_primary_endpoint" {
  description = "Primary endpoint of DR Redis cluster"
  value       = aws_elasticache_replication_group.dr_redis.primary_endpoint_address
  sensitive   = true
}

output "dr_redis_reader_endpoint" {
  description = "Reader endpoint of DR Redis cluster"
  value       = aws_elasticache_replication_group.dr_redis.reader_endpoint_address
  sensitive   = true
}

output "redis_global_replication_group_id" {
  description = "ID of the Redis Global Datastore"
  value       = aws_elasticache_global_replication_group.payment_redis_global.id
}
