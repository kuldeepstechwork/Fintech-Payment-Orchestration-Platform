# AWS Glue Schema Registry for Kafka event schema governance
# Enforces BACKWARD compatibility: consumers can read events from previous schema versions.
# This prevents silent consumer breakage when producers evolve their event schemas.
#
# Architecture:
#   Payment Service (producer)
#     → validates payload against Glue schema before writing outbox record
#     → Debezium CDC reads outbox and produces to MSK
#   MSK Topic
#     → consumers validate/deserialize using the same schema from Glue
#
# Compatibility matrix (BACKWARD):
#   ✓ Producer can ADD optional fields (consumers ignore unknown fields)
#   ✓ Producer can make required fields optional
#   ✗ Producer CANNOT remove required fields
#   ✗ Producer CANNOT change field types
#
# To evolve a schema safely:
#   1. Add new optional field to schema definition below
#   2. Apply terraform (creates new schema version in Glue)
#   3. Deploy producers that may set the new field
#   4. Deploy consumers that handle the new field
#   5. Make the field required only after all consumers handle it

resource "aws_glue_registry" "payment_events" {
  registry_name = "${var.environment}-payment-events-registry"
  description   = "Schema registry for all payment platform Kafka events. Enforces BACKWARD compatibility."

  tags = merge(var.tags, {
    Component   = "schema-registry"
    ManagedBy   = "terraform"
    Environment = var.environment
  })
}

# ─── EVENT SCHEMAS ────────────────────────────────────────────────────────────

resource "aws_glue_schema" "payment_initiated" {
  registry_arn      = aws_glue_registry.payment_events.arn
  schema_name       = "PaymentInitiated"
  data_format       = "JSON"
  compatibility     = "BACKWARD"
  description       = "Fired when a payment request is received and validated"
  schema_definition = jsonencode({
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "PaymentInitiated"
    type      = "object"
    required  = [
      "payment_id", "merchant_id", "tenant_id",
      "amount", "currency", "idempotency_key",
      "initiated_at", "schema_version"
    ]
    properties = {
      payment_id      = { type = "string", format = "uuid" }
      merchant_id     = { type = "string" }
      tenant_id       = { type = "string" }
      amount          = { type = "integer", minimum = 1, description = "Amount in minor currency units (cents)" }
      currency        = { type = "string", pattern = "^[A-Z]{3}$", description = "ISO 4217 currency code" }
      idempotency_key = { type = "string", minLength = 1 }
      initiated_at    = { type = "string", format = "date-time" }
      schema_version  = { type = "string" }
      metadata        = { type = "object", description = "Optional merchant-provided metadata" }
    }
    additionalProperties = false
  })

  tags = merge(var.tags, { EventType = "PaymentInitiated" })
}

resource "aws_glue_schema" "payment_authorized" {
  registry_arn      = aws_glue_registry.payment_events.arn
  schema_name       = "PaymentAuthorized"
  data_format       = "JSON"
  compatibility     = "BACKWARD"
  description       = "Fired when a payment is successfully authorized by the gateway"
  schema_definition = jsonencode({
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "PaymentAuthorized"
    type      = "object"
    required  = [
      "payment_id", "gateway", "authorization_id",
      "authorized_at", "schema_version"
    ]
    properties = {
      payment_id           = { type = "string", format = "uuid" }
      gateway              = { type = "string", enum = ["stripe", "adyen", "braintree"] }
      authorization_id     = { type = "string", description = "Gateway-assigned authorization code" }
      authorized_at        = { type = "string", format = "date-time" }
      schema_version       = { type = "string" }
      gateway_response_code = { type = "string", description = "Raw response code from gateway" }
    }
    additionalProperties = false
  })

  tags = merge(var.tags, { EventType = "PaymentAuthorized" })
}

resource "aws_glue_schema" "payment_captured" {
  registry_arn      = aws_glue_registry.payment_events.arn
  schema_name       = "PaymentCaptured"
  data_format       = "JSON"
  compatibility     = "BACKWARD"
  description       = "Fired when authorized funds are captured and settlement is triggered"
  schema_definition = jsonencode({
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "PaymentCaptured"
    type      = "object"
    required  = [
      "payment_id", "merchant_id", "amount", "currency",
      "gateway", "captured_at", "schema_version"
    ]
    properties = {
      payment_id     = { type = "string", format = "uuid" }
      merchant_id    = { type = "string" }
      tenant_id      = { type = "string" }
      amount         = { type = "integer", minimum = 1 }
      currency       = { type = "string", pattern = "^[A-Z]{3}$" }
      gateway        = { type = "string", enum = ["stripe", "adyen", "braintree"] }
      captured_at    = { type = "string", format = "date-time" }
      schema_version = { type = "string" }
    }
    additionalProperties = false
  })

  tags = merge(var.tags, { EventType = "PaymentCaptured" })
}

resource "aws_glue_schema" "payment_failed" {
  registry_arn      = aws_glue_registry.payment_events.arn
  schema_name       = "PaymentFailed"
  data_format       = "JSON"
  compatibility     = "BACKWARD"
  description       = "Fired when a payment fails at any stage of processing"
  schema_definition = jsonencode({
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "PaymentFailed"
    type      = "object"
    required  = [
      "payment_id", "failure_reason", "failure_code",
      "failed_at", "schema_version"
    ]
    properties = {
      payment_id        = { type = "string", format = "uuid" }
      failure_reason    = { type = "string" }
      failure_code      = { type = "string", description = "Machine-readable code e.g. INSUFFICIENT_FUNDS" }
      failed_at         = { type = "string", format = "date-time" }
      schema_version    = { type = "string" }
      gateway           = { type = "string", enum = ["stripe", "adyen", "braintree"] }
      gateway_error_code = { type = "string" }
      retryable         = { type = "boolean" }
    }
    additionalProperties = false
  })

  tags = merge(var.tags, { EventType = "PaymentFailed" })
}

resource "aws_glue_schema" "settlement_batch_created" {
  registry_arn      = aws_glue_registry.payment_events.arn
  schema_name       = "SettlementBatchCreated"
  data_format       = "JSON"
  compatibility     = "BACKWARD"
  description       = "Fired when a settlement batch is created for end-of-day processing"
  schema_definition = jsonencode({
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "SettlementBatchCreated"
    type      = "object"
    required  = [
      "batch_id", "merchant_id", "total_amount", "currency",
      "payment_count", "created_at", "schema_version"
    ]
    properties = {
      batch_id        = { type = "string", format = "uuid" }
      merchant_id     = { type = "string" }
      tenant_id       = { type = "string" }
      total_amount    = { type = "integer", minimum = 1 }
      currency        = { type = "string", pattern = "^[A-Z]{3}$" }
      payment_count   = { type = "integer", minimum = 1 }
      created_at      = { type = "string", format = "date-time" }
      schema_version  = { type = "string" }
      settlement_date = { type = "string", format = "date" }
    }
    additionalProperties = false
  })

  tags = merge(var.tags, { EventType = "SettlementBatchCreated" })
}

resource "aws_glue_schema" "notification_sent" {
  registry_arn      = aws_glue_registry.payment_events.arn
  schema_name       = "NotificationSent"
  data_format       = "JSON"
  compatibility     = "BACKWARD"
  description       = "Fired when a payment notification is successfully delivered"
  schema_definition = jsonencode({
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "NotificationSent"
    type      = "object"
    required  = [
      "notification_id", "payment_id", "channel",
      "recipient", "sent_at", "schema_version"
    ]
    properties = {
      notification_id = { type = "string", format = "uuid" }
      payment_id      = { type = "string", format = "uuid" }
      channel         = { type = "string", enum = ["email", "sms", "webhook", "push"] }
      recipient       = { type = "string" }
      sent_at         = { type = "string", format = "date-time" }
      schema_version  = { type = "string" }
      template_id     = { type = "string" }
      delivery_id     = { type = "string" }
    }
    additionalProperties = false
  })

  tags = merge(var.tags, { EventType = "NotificationSent" })
}

# ─── IAM POLICIES ─────────────────────────────────────────────────────────────

# Policy for MSK producers (payment-service, settlement-service, notification-service)
# Producers need read access to validate schemas before publishing events.
resource "aws_iam_policy" "schema_registry_producer" {
  name        = "${var.environment}-schema-registry-producer"
  description = "Allow MSK producers to read schemas from Glue Schema Registry for validation"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadSchemaRegistry"
        Effect = "Allow"
        Action = [
          "glue:GetRegistry",
          "glue:GetSchema",
          "glue:GetSchemaVersion",
          "glue:GetSchemaByDefinition",
          "glue:QuerySchemaVersionMetadata",
          "glue:ListSchemas",
          "glue:ListSchemaVersions",
        ]
        Resource = [
          aws_glue_registry.payment_events.arn,
          "${aws_glue_registry.payment_events.arn}/schema/*",
        ]
      }
    ]
  })

  tags = var.tags
}

# Policy for CI/CD pipeline to register new schema versions during deployments
resource "aws_iam_policy" "schema_registry_admin" {
  name        = "${var.environment}-schema-registry-admin"
  description = "Allow CI/CD to register schema versions in Glue Schema Registry"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AdminSchemaRegistry"
        Effect = "Allow"
        Action = [
          "glue:GetRegistry",
          "glue:GetSchema",
          "glue:GetSchemaVersion",
          "glue:GetSchemaByDefinition",
          "glue:QuerySchemaVersionMetadata",
          "glue:ListSchemas",
          "glue:ListSchemaVersions",
          "glue:CreateSchema",
          "glue:RegisterSchemaVersion",
          "glue:UpdateRegistry",
          "glue:PutSchemaVersionMetadata",
          "glue:RemoveSchemaVersionMetadata",
        ]
        Resource = [
          aws_glue_registry.payment_events.arn,
          "${aws_glue_registry.payment_events.arn}/schema/*",
        ]
      }
    ]
  })

  tags = var.tags
}

# ─── OUTPUTS ──────────────────────────────────────────────────────────────────

output "schema_registry_arn" {
  description = "ARN of the Glue Schema Registry"
  value       = aws_glue_registry.payment_events.arn
}

output "schema_registry_name" {
  description = "Name of the Glue Schema Registry"
  value       = aws_glue_registry.payment_events.registry_name
}

output "schema_arns" {
  description = "ARNs of all registered event schemas"
  value = {
    payment_initiated      = aws_glue_schema.payment_initiated.arn
    payment_authorized     = aws_glue_schema.payment_authorized.arn
    payment_captured       = aws_glue_schema.payment_captured.arn
    payment_failed         = aws_glue_schema.payment_failed.arn
    settlement_batch_created = aws_glue_schema.settlement_batch_created.arn
    notification_sent      = aws_glue_schema.notification_sent.arn
  }
}

output "producer_policy_arn" {
  description = "IAM policy ARN for MSK producer schema access"
  value       = aws_iam_policy.schema_registry_producer.arn
}

output "admin_policy_arn" {
  description = "IAM policy ARN for CI/CD schema registration"
  value       = aws_iam_policy.schema_registry_admin.arn
}
