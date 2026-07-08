# AWS Config for the Payment Orchestration Platform
#
# Enforces continuous compliance monitoring for PCI DSS requirements:
#   - Encryption at rest (RDS, EBS, S3)
#   - Network controls (VPC flow logs, SSH restrictions)
#   - IAM controls (root key, MFA)
#   - EKS security (secrets encryption)
#
# Config rules map to PCI DSS v4.0 requirements:
#   - Req 2.2: System hardening (restricted-ssh)
#   - Req 3.4: PAN encryption at rest (rds-storage-encrypted, encrypted-volumes)
#   - Req 7.3: Access control (iam-root-access-key-check, mfa-enabled)
#   - Req 10.2: Audit logging (vpc-flow-logs-enabled)
#   - Req 12.3: Risk assessment (s3-bucket-public-read-prohibited)

locals {
  config_tags = {
    Environment = var.environment
    Project     = "payment-orchestration-platform"
    ManagedBy   = "terraform"
    CostCenter  = "security"
    PCI         = "in-scope"
  }
}

# ─────────────────────────────────────────────────────────────────────────────
# IAM Role for AWS Config Recorder
# ─────────────────────────────────────────────────────────────────────────────

data "aws_iam_policy_document" "config_assume_role" {
  statement {
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["config.amazonaws.com"]
    }
    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "config_recorder" {
  name               = "payment-platform-config-recorder-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.config_assume_role.json

  tags = local.config_tags
}

resource "aws_iam_role_policy_attachment" "config_recorder_managed" {
  role       = aws_iam_role.config_recorder.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWS_ConfigRole"
}

data "aws_iam_policy_document" "config_s3_delivery" {
  statement {
    sid    = "AllowConfigS3Delivery"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:PutObjectAcl",
    ]
    resources = [
      "${aws_s3_bucket.config_snapshots.arn}/AWSLogs/${data.aws_caller_identity.current.account_id}/Config/*",
    ]
    condition {
      test     = "StringEquals"
      variable = "s3:x-amz-acl"
      values   = ["bucket-owner-full-control"]
    }
  }

  statement {
    sid    = "AllowConfigS3BucketCheck"
    effect = "Allow"
    actions = ["s3:GetBucketAcl"]
    resources = [aws_s3_bucket.config_snapshots.arn]
  }
}

resource "aws_iam_role_policy" "config_s3_delivery" {
  name   = "config-s3-delivery-${var.environment}"
  role   = aws_iam_role.config_recorder.id
  policy = data.aws_iam_policy_document.config_s3_delivery.json
}

# ─────────────────────────────────────────────────────────────────────────────
# S3 Bucket for Config Snapshots and History
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_s3_bucket" "config_snapshots" {
  bucket = "payment-platform-config-snapshots-${var.environment}-${data.aws_caller_identity.current.account_id}"

  tags = merge(local.config_tags, {
    Name    = "config-snapshots-${var.environment}"
    Purpose = "AWS Config configuration snapshots and history"
  })
}

resource "aws_s3_bucket_versioning" "config_snapshots" {
  bucket = aws_s3_bucket.config_snapshots.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "config_snapshots" {
  bucket = aws_s3_bucket.config_snapshots.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.config_snapshots.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "config_snapshots" {
  bucket                  = aws_s3_bucket.config_snapshots.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "config_snapshots" {
  bucket = aws_s3_bucket.config_snapshots.id

  rule {
    id     = "config-snapshots-retention"
    status = "Enabled"

    filter {
      prefix = "AWSLogs/"
    }

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 365
      storage_class = "GLACIER"
    }

    expiration {
      # PCI DSS requires audit logs for at least 1 year; keep 3 years
      days = 1095
    }
  }
}

data "aws_iam_policy_document" "config_s3_bucket_policy" {
  statement {
    sid    = "DenyNonSecureTransport"
    effect = "Deny"
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    actions   = ["s3:*"]
    resources = [
      aws_s3_bucket.config_snapshots.arn,
      "${aws_s3_bucket.config_snapshots.arn}/*",
    ]
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid    = "AllowConfigDelivery"
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["config.amazonaws.com"]
    }
    actions   = ["s3:PutObject", "s3:GetBucketAcl"]
    resources = [
      aws_s3_bucket.config_snapshots.arn,
      "${aws_s3_bucket.config_snapshots.arn}/*",
    ]
  }
}

resource "aws_s3_bucket_policy" "config_snapshots" {
  bucket = aws_s3_bucket.config_snapshots.id
  policy = data.aws_iam_policy_document.config_s3_bucket_policy.json
}

resource "aws_kms_key" "config_snapshots" {
  description             = "KMS key for AWS Config snapshot encryption - ${var.environment}"
  deletion_window_in_days = 14
  enable_key_rotation     = true
  tags                    = local.config_tags
}

resource "aws_kms_alias" "config_snapshots" {
  name          = "alias/payment-platform-config-${var.environment}"
  target_key_id = aws_kms_key.config_snapshots.key_id
}

# ─────────────────────────────────────────────────────────────────────────────
# AWS Config Recorder
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_config_configuration_recorder" "payment_platform" {
  name     = "payment-platform-config-${var.environment}"
  role_arn = aws_iam_role.config_recorder.arn

  recording_group {
    all_supported                 = true
    include_global_resource_types = true
  }
}

resource "aws_config_configuration_recorder_status" "payment_platform" {
  name       = aws_config_configuration_recorder.payment_platform.name
  is_enabled = true

  depends_on = [aws_config_delivery_channel.payment_platform]
}

# ─────────────────────────────────────────────────────────────────────────────
# AWS Config Delivery Channel
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_config_delivery_channel" "payment_platform" {
  name           = "payment-platform-config-delivery-${var.environment}"
  s3_bucket_name = aws_s3_bucket.config_snapshots.bucket
  s3_key_prefix  = "AWSLogs"
  sns_topic_arn  = aws_sns_topic.config_notifications.arn

  snapshot_delivery_properties {
    delivery_frequency = "TwentyFour_Hours"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
}

# ─────────────────────────────────────────────────────────────────────────────
# SNS Topic for Config Notifications
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_sns_topic" "config_notifications" {
  name              = "payment-platform-config-notifications-${var.environment}"
  kms_master_key_id = aws_kms_key.config_snapshots.arn

  tags = local.config_tags
}

resource "aws_sns_topic" "security_alerts" {
  name              = "payment-platform-security-alerts-${var.environment}"
  kms_master_key_id = aws_kms_key.config_snapshots.arn

  tags = merge(local.config_tags, {
    Purpose = "Security violation alerts from WAF and Config"
  })
}

# ─────────────────────────────────────────────────────────────────────────────
# AWS Config Rules
# ─────────────────────────────────────────────────────────────────────────────

# RDS encryption at rest (PCI DSS 3.5 — encrypt stored cardholder data)
resource "aws_config_config_rule" "rds_storage_encrypted" {
  name        = "rds-storage-encrypted-${var.environment}"
  description = "Checks that RDS instances are encrypted at rest. PCI DSS 3.5."

  source {
    owner             = "AWS"
    source_identifier = "RDS_STORAGE_ENCRYPTED"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# RDS Multi-AZ (PCI DSS 12.3 — availability)
resource "aws_config_config_rule" "rds_multi_az" {
  name        = "rds-multi-az-support-${var.environment}"
  description = "Checks that RDS instances have Multi-AZ enabled. PCI DSS 12.3."

  source {
    owner             = "AWS"
    source_identifier = "RDS_MULTI_AZ_SUPPORT"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# VPC Flow Logs (PCI DSS 10.2 — audit logging for network traffic)
resource "aws_config_config_rule" "vpc_flow_logs_enabled" {
  name        = "vpc-flow-logs-enabled-${var.environment}"
  description = "Checks that VPC flow logs are enabled. PCI DSS 10.2."

  source {
    owner             = "AWS"
    source_identifier = "VPC_FLOW_LOGS_ENABLED"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# EBS encryption (PCI DSS 3.5 — encrypt stored data)
resource "aws_config_config_rule" "encrypted_volumes" {
  name        = "encrypted-volumes-${var.environment}"
  description = "Checks that EBS volumes attached to EC2 instances are encrypted. PCI DSS 3.5."

  source {
    owner             = "AWS"
    source_identifier = "ENCRYPTED_VOLUMES"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# S3 Server-Side Encryption (PCI DSS 3.5)
resource "aws_config_config_rule" "s3_bucket_sse_enabled" {
  name        = "s3-bucket-server-side-encryption-enabled-${var.environment}"
  description = "Checks that S3 buckets have server-side encryption enabled. PCI DSS 3.5."

  source {
    owner             = "AWS"
    source_identifier = "S3_BUCKET_SERVER_SIDE_ENCRYPTION_ENABLED"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# S3 Public Read Prohibited (PCI DSS 1.3 — restrict inbound traffic)
resource "aws_config_config_rule" "s3_bucket_public_read_prohibited" {
  name        = "s3-bucket-public-read-prohibited-${var.environment}"
  description = "Checks that S3 buckets do not allow public read access. PCI DSS 1.3."

  source {
    owner             = "AWS"
    source_identifier = "S3_BUCKET_PUBLIC_READ_PROHIBITED"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# IAM Root Access Key (PCI DSS 7.1 — restrict access by least privilege)
resource "aws_config_config_rule" "iam_root_access_key_check" {
  name        = "iam-root-access-key-check-${var.environment}"
  description = "Checks that the root account does not have active access keys. PCI DSS 7.1."

  source {
    owner             = "AWS"
    source_identifier = "IAM_ROOT_ACCESS_KEY_CHECK"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# MFA for IAM Console Access (PCI DSS 8.3 — MFA for admin access)
resource "aws_config_config_rule" "mfa_enabled_for_iam_console_access" {
  name        = "mfa-enabled-for-iam-console-access-${var.environment}"
  description = "Checks that MFA is enabled for IAM users with console access. PCI DSS 8.3."

  source {
    owner             = "AWS"
    source_identifier = "MFA_ENABLED_FOR_IAM_CONSOLE_ACCESS"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# EKS Secrets Encrypted (PCI DSS 3.5 — encrypt Kubernetes secrets)
resource "aws_config_config_rule" "eks_secrets_encrypted" {
  name        = "eks-secrets-encrypted-${var.environment}"
  description = "Checks that EKS clusters encrypt Kubernetes secrets with KMS. PCI DSS 3.5."

  source {
    owner             = "AWS"
    source_identifier = "EKS_SECRETS_ENCRYPTED"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# Restricted SSH (PCI DSS 1.2 — no unrestricted SSH from internet)
resource "aws_config_config_rule" "restricted_ssh" {
  name        = "restricted-ssh-${var.environment}"
  description = "Checks that security groups do not allow unrestricted SSH (port 22). PCI DSS 1.2."

  source {
    owner             = "AWS"
    source_identifier = "INCOMING_SSH_DISABLED"
  }

  depends_on = [aws_config_configuration_recorder.payment_platform]
  tags       = local.config_tags
}

# ─────────────────────────────────────────────────────────────────────────────
# PCI DSS Conformance Pack
# Uses AWS-managed template for PCI DSS operational best practices
# ─────────────────────────────────────────────────────────────────────────────

resource "aws_config_conformance_pack" "pci_dss" {
  name = "payment-platform-pci-dss-${var.environment}"

  template_ssm_document_details {
    document_name    = "Operational-Best-Practices-for-PCI-DSS"
    document_version = "$LATEST"
  }

  depends_on = [
    aws_config_configuration_recorder_status.payment_platform,
    aws_config_delivery_channel.payment_platform,
  ]
}

# ─────────────────────────────────────────────────────────────────────────────
# Config Rule Remediation — Critical Violations
# Auto-remediation via SSM Automation for the most critical PCI controls
# ─────────────────────────────────────────────────────────────────────────────

# IAM role for SSM remediation actions
data "aws_iam_policy_document" "ssm_remediation_assume" {
  statement {
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["ssm.amazonaws.com"]
    }
    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "config_remediation" {
  name               = "payment-platform-config-remediation-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ssm_remediation_assume.json
  tags               = local.config_tags
}

resource "aws_iam_role_policy_attachment" "config_remediation_ssm" {
  role       = aws_iam_role.config_remediation.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonSSMAutomationRole"
}

# Remediation: Publish to SNS on S3 public read violation
resource "aws_config_remediation_configuration" "s3_public_read" {
  config_rule_name = aws_config_config_rule.s3_bucket_public_read_prohibited.name
  target_type      = "SSM_DOCUMENT"
  target_id        = "AWS-PublishSNSNotification"

  parameter {
    name         = "TopicArn"
    static_value = aws_sns_topic.security_alerts.arn
  }

  parameter {
    name         = "Message"
    static_value = "CRITICAL: S3 bucket public read access detected in payment platform. Immediate remediation required. PCI DSS violation."
  }

  automatic                  = true
  maximum_automatic_attempts = 3
  retry_attempt_seconds      = 60

  execution_controls {
    ssm_controls {
      concurrent_execution_rate_percentage = 25
      error_percentage                     = 20
    }
  }
}

# Remediation: Alert on root access key detection
resource "aws_config_remediation_configuration" "root_access_key" {
  config_rule_name = aws_config_config_rule.iam_root_access_key_check.name
  target_type      = "SSM_DOCUMENT"
  target_id        = "AWS-PublishSNSNotification"

  parameter {
    name         = "TopicArn"
    static_value = aws_sns_topic.security_alerts.arn
  }

  parameter {
    name         = "Message"
    static_value = "CRITICAL: AWS root account has active access keys. This violates PCI DSS 7.1. Deactivate immediately."
  }

  automatic                  = true
  maximum_automatic_attempts = 3
  retry_attempt_seconds      = 60

  execution_controls {
    ssm_controls {
      concurrent_execution_rate_percentage = 25
      error_percentage                     = 20
    }
  }
}

# Remediation: Alert on unencrypted RDS storage
resource "aws_config_remediation_configuration" "rds_unencrypted" {
  config_rule_name = aws_config_config_rule.rds_storage_encrypted.name
  target_type      = "SSM_DOCUMENT"
  target_id        = "AWS-PublishSNSNotification"

  parameter {
    name         = "TopicArn"
    static_value = aws_sns_topic.security_alerts.arn
  }

  parameter {
    name         = "Message"
    static_value = "CRITICAL: Unencrypted RDS instance detected in payment platform. Cardholder data may be at risk. PCI DSS 3.5 violation."
  }

  automatic                  = true
  maximum_automatic_attempts = 3
  retry_attempt_seconds      = 60

  execution_controls {
    ssm_controls {
      concurrent_execution_rate_percentage = 25
      error_percentage                     = 20
    }
  }
}
