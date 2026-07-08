# AWS WAFv2 for the Payment Orchestration Platform
#
# Rules in priority order:
#   1. AWSManagedRulesCommonRuleSet       - OWASP Top 10 protections
#   2. AWSManagedRulesKnownBadInputsRuleSet - Log4Shell, Spring4Shell, etc.
#   3. AWSManagedRulesSQLiRuleSet         - SQL injection patterns
#   4. IP-level rate limit (1000 req/5min) - DDoS / credential stuffing
#   5. Payment POST rate limit (100 req/min) - Payment endpoint abuse

locals {
  waf_tags = {
    Environment = var.environment
    Project     = "payment-orchestration-platform"
    ManagedBy   = "terraform"
    CostCenter  = "security"
    PCI         = "in-scope"
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# S3 Bucket for WAF Logs
# WAF logging requires bucket names to be prefixed with "aws-waf-logs-"
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_s3_bucket" "waf_logs" {
  bucket = "aws-waf-logs-${var.environment}-payment-platform-${data.aws_caller_identity.current.account_id}"

  tags = merge(local.waf_tags, {
    Name    = "waf-logs-${var.environment}"
    Purpose = "WAF access logs for PCI DSS audit trail"
  })
}

resource "aws_s3_bucket_versioning" "waf_logs" {
  bucket = aws_s3_bucket.waf_logs.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "waf_logs" {
  bucket = aws_s3_bucket.waf_logs.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.waf_logs.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "waf_logs" {
  bucket = aws_s3_bucket.waf_logs.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "waf_logs" {
  bucket = aws_s3_bucket.waf_logs.id

  rule {
    id     = "waf-logs-retention-90-days"
    status = "Enabled"

    filter {
      prefix = "AWSLogs/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 60
      storage_class = "GLACIER"
    }

    expiration {
      days = 90
    }

    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }
}

resource "aws_kms_key" "waf_logs" {
  description             = "KMS key for WAF log encryption - ${var.environment}"
  deletion_window_in_days = 14
  enable_key_rotation     = true

  tags = local.waf_tags
}

resource "aws_kms_alias" "waf_logs" {
  name          = "alias/payment-platform-waf-logs-${var.environment}"
  target_key_id = aws_kms_key.waf_logs.key_id
}

# ─────────────────────────────────────────────────────────────────────────────
# WAFv2 Web ACL
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_wafv2_web_acl" "payment_api" {
  name        = "payment-api-waf-${var.environment}"
  description = "WAF rules for the Payment Orchestration Platform API"
  scope       = "REGIONAL"

  default_action {
    allow {}
  }

  # Rule 1: AWS Managed Common Rule Set (OWASP Top 10)
  rule {
    name     = "AWSManagedRulesCommonRuleSet"
    priority = 1

    override_action {
      none {}
    }

    statement {
      managed_rule_group_statement {
        name        = "AWSManagedRulesCommonRuleSet"
        vendor_name = "AWS"

        # Exclude size restrictions that would block large payment batch uploads
        rule_action_override {
          name = "SizeRestrictions_BODY"
          action_to_use {
            count {}
          }
        }
      }
    }

    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "AWSManagedRulesCommonRuleSetMetric"
      sampled_requests_enabled   = true
    }
  }

  # Rule 2: Known Bad Inputs (Log4Shell, Spring4Shell, SSRF)
  rule {
    name     = "AWSManagedRulesKnownBadInputsRuleSet"
    priority = 2

    override_action {
      none {}
    }

    statement {
      managed_rule_group_statement {
        name        = "AWSManagedRulesKnownBadInputsRuleSet"
        vendor_name = "AWS"
      }
    }

    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "AWSManagedRulesKnownBadInputsRuleSetMetric"
      sampled_requests_enabled   = true
    }
  }

  # Rule 3: SQL Injection Protection
  rule {
    name     = "AWSManagedRulesSQLiRuleSet"
    priority = 3

    override_action {
      none {}
    }

    statement {
      managed_rule_group_statement {
        name        = "AWSManagedRulesSQLiRuleSet"
        vendor_name = "AWS"
      }
    }

    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "AWSManagedRulesSQLiRuleSetMetric"
      sampled_requests_enabled   = true
    }
  }

  # Rule 4: IP-level rate limit — 1000 requests per 5 minutes per IP
  # Protects against DDoS and credential stuffing attacks
  rule {
    name     = "IPRateLimit"
    priority = 4

    action {
      block {
        custom_response {
          response_code = 429
          response_header {
            name  = "Retry-After"
            value = "300"
          }
        }
      }
    }

    statement {
      rate_based_statement {
        limit              = 1000
        aggregate_key_type = "IP"
      }
    }

    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "IPRateLimitMetric"
      sampled_requests_enabled   = true
    }
  }

  # Rule 5: Payment POST endpoint rate limit — 100 requests per minute per IP
  # Prevents payment brute-force / card testing attacks
  rule {
    name     = "PaymentPOSTRateLimit"
    priority = 5

    action {
      block {
        custom_response {
          response_code = 429
          response_header {
            name  = "Retry-After"
            value = "60"
          }
        }
      }
    }

    statement {
      rate_based_statement {
        limit              = 100
        aggregate_key_type = "IP"

        scope_down_statement {
          and_statement {
            statement {
              byte_match_statement {
                search_string         = "/api/v1/payments"
                field_to_match {
                  uri_path {}
                }
                text_transformation {
                  priority = 0
                  type     = "LOWERCASE"
                }
                positional_constraint = "STARTS_WITH"
              }
            }
            statement {
              byte_match_statement {
                search_string         = "POST"
                field_to_match {
                  method {}
                }
                text_transformation {
                  priority = 0
                  type     = "NONE"
                }
                positional_constraint = "EXACTLY"
              }
            }
          }
        }
      }
    }

    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "PaymentPOSTRateLimitMetric"
      sampled_requests_enabled   = true
    }
  }

  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "PaymentAPIWAFMetric"
    sampled_requests_enabled   = true
  }

  tags = merge(local.waf_tags, {
    Name = "payment-api-waf-${var.environment}"
  })
}

# ─────────────────────────────────────────────────────────────────────────────
# Associate WAF with the Application Load Balancer
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_wafv2_web_acl_association" "payment_api_alb" {
  resource_arn = aws_lb.payment_api.arn
  web_acl_arn  = aws_wafv2_web_acl.payment_api.arn
}

# ─────────────────────────────────────────────────────────────────────────────
# WAF Logging Configuration
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_wafv2_web_acl_logging_configuration" "payment_api" {
  log_destination_configs = [aws_s3_bucket.waf_logs.arn]
  resource_arn            = aws_wafv2_web_acl.payment_api.arn

  # Redact sensitive fields from WAF logs (PCI DSS compliance)
  redacted_fields {
    single_header {
      name = "authorization"
    }
  }

  redacted_fields {
    single_header {
      name = "x-api-key"
    }
  }

  logging_filter {
    default_behavior = "KEEP"

    filter {
      behavior = "KEEP"

      condition {
        action_condition {
          action = "BLOCK"
        }
      }

      requirement = "MEETS_ANY"
    }

    filter {
      behavior = "KEEP"

      condition {
        action_condition {
          action = "COUNT"
        }
      }

      requirement = "MEETS_ANY"
    }
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# CloudWatch Alarms for WAF metrics
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "waf_blocked_requests" {
  alarm_name          = "payment-waf-high-block-rate-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "BlockedRequests"
  namespace           = "AWS/WAFV2"
  period              = 300
  statistic           = "Sum"
  threshold           = 100
  alarm_description   = "WAF is blocking an unusually high number of requests — possible attack in progress"
  treat_missing_data  = "notBreaching"

  dimensions = {
    WebACL = aws_wafv2_web_acl.payment_api.name
    Region = data.aws_region.current.name
    Rule   = "ALL"
  }

  alarm_actions = [aws_sns_topic.security_alerts.arn]
  ok_actions    = [aws_sns_topic.security_alerts.arn]

  tags = local.waf_tags
}

resource "aws_cloudwatch_metric_alarm" "payment_rate_limit_triggers" {
  alarm_name          = "payment-endpoint-rate-limit-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "BlockedRequests"
  namespace           = "AWS/WAFV2"
  period              = 60
  statistic           = "Sum"
  threshold           = 10
  alarm_description   = "Payment POST rate limit is triggering frequently — possible card testing attack"
  treat_missing_data  = "notBreaching"

  dimensions = {
    WebACL = aws_wafv2_web_acl.payment_api.name
    Region = data.aws_region.current.name
    Rule   = "PaymentPOSTRateLimitMetric"
  }

  alarm_actions = [aws_sns_topic.security_alerts.arn]

  tags = local.waf_tags
}

# ─────────────────────────────────────────────────────────────────────────────
# Data sources
# ─────────────────────────────────────────────────────────────────────────────

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
