"""
AWS Glue Schema Registry client for Kafka event schema governance.

Local adaptation of services/shared/kafka/schema_registry_client.py — see
CLAUDE.md's "Multi-tenancy"-adjacent architecture notes on why payment-service
carries its own copy instead of importing the shared package (Docker build
context for each service does not include services/shared). Validated
payloads are canonically-shaped for the schema check only — the outbox event
actually published keeps the platform's existing internal payload shape (see
app/saga/payment_saga.py's _persist_events for why).

Responsibilities:
- Validate outbox event payloads against their registered JSON schema before
  the saga persists them, so a producer-side schema break is caught immediately
  instead of silently reaching consumers (settlement-service, notification-service, etc.)
- Cache schema lookups to avoid per-message Glue API calls on the hot path
- Fall back to the local schema (below) if Glue is unreachable — never blocks
  a payment on an AWS API outage

Schema compatibility: BACKWARD (consumers on the new schema can read events
produced with the old schema). Producers may add optional fields; may not
remove required fields or change field types.
"""

import json
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

import structlog

logger = structlog.get_logger(__name__)

# ─── SCHEMA DEFINITIONS ────────────────────────────────────────────────────
# Canonical JSON Schema definitions for payment lifecycle events. These are
# the source of truth and mirror what's registered in AWS Glue.

PAYMENT_EVENT_SCHEMAS: Dict[str, Dict[str, Any]] = {
    "PaymentInitiated": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentInitiated",
        "type": "object",
        "required": [
            "payment_id",
            "merchant_id",
            "tenant_id",
            "amount",
            "currency",
            "idempotency_key",
            "initiated_at",
            "schema_version",
        ],
        "properties": {
            "payment_id": {"type": "string", "format": "uuid"},
            "merchant_id": {"type": "string"},
            "tenant_id": {"type": "string"},
            "amount": {"type": "integer", "minimum": 1},
            "currency": {"type": "string", "pattern": "^[A-Z]{3}$"},
            "idempotency_key": {"type": "string", "minLength": 1},
            "initiated_at": {"type": "string", "format": "date-time"},
            "schema_version": {"type": "string"},
            "metadata": {"type": "object"},
        },
        "additionalProperties": False,
    },
    "PaymentAuthorized": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentAuthorized",
        "type": "object",
        "required": [
            "payment_id",
            "gateway",
            "authorization_id",
            "authorized_at",
            "schema_version",
        ],
        "properties": {
            "payment_id": {"type": "string", "format": "uuid"},
            "gateway": {"type": "string", "enum": ["stripe", "adyen", "braintree"]},
            "authorization_id": {"type": "string"},
            "authorized_at": {"type": "string", "format": "date-time"},
            "schema_version": {"type": "string"},
            "gateway_response_code": {"type": "string"},
        },
        "additionalProperties": False,
    },
    "PaymentCaptured": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentCaptured",
        "type": "object",
        "required": [
            "payment_id",
            "merchant_id",
            "amount",
            "currency",
            "gateway",
            "captured_at",
            "schema_version",
        ],
        "properties": {
            "payment_id": {"type": "string", "format": "uuid"},
            "merchant_id": {"type": "string"},
            "tenant_id": {"type": "string"},
            "amount": {"type": "integer", "minimum": 1},
            "currency": {"type": "string", "pattern": "^[A-Z]{3}$"},
            "gateway": {"type": "string", "enum": ["stripe", "adyen", "braintree"]},
            "captured_at": {"type": "string", "format": "date-time"},
            "schema_version": {"type": "string"},
        },
        "additionalProperties": False,
    },
    "PaymentFailed": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentFailed",
        "type": "object",
        "required": [
            "payment_id",
            "failure_reason",
            "failure_code",
            "failed_at",
            "schema_version",
        ],
        "properties": {
            "payment_id": {"type": "string", "format": "uuid"},
            "failure_reason": {"type": "string"},
            "failure_code": {"type": "string"},
            "failed_at": {"type": "string", "format": "date-time"},
            "schema_version": {"type": "string"},
            "gateway": {"type": "string", "enum": ["stripe", "adyen", "braintree"]},
            "gateway_error_code": {"type": "string"},
            "retryable": {"type": "boolean"},
        },
        "additionalProperties": False,
    },
}


@dataclass
class CachedSchema:
    schema: Dict[str, Any]
    arn: str
    fetched_at: float
    ttl_seconds: float = 300.0

    def is_expired(self) -> bool:
        return (time.monotonic() - self.fetched_at) > self.ttl_seconds


class GlueSchemaRegistryClient:
    """
    AWS Glue Schema Registry client for payment event schema governance.

    validate_event() is the only method the saga calls on the hot path;
    register_schema()/get_latest_schema() exist for deploy-time schema
    registration and cache-backed validation respectively.
    """

    def __init__(
        self,
        registry_name: str,
        region_name: str = "us-east-1",
        cache_ttl: float = 300.0,
    ):
        self.registry_name = registry_name
        self.region_name = region_name
        self.cache_ttl = cache_ttl
        self._cache: Dict[str, CachedSchema] = {}
        self._local_schemas = PAYMENT_EVENT_SCHEMAS

        self._glue = None
        try:
            import boto3

            self._glue = boto3.client("glue", region_name=region_name)
        except Exception as e:
            logger.warning(
                "glue_client_unavailable_using_local_schemas_only", error=str(e)
            )

        logger.info(
            "schema_registry_client_initialized",
            registry=registry_name,
            region=region_name,
            local_schemas=list(self._local_schemas.keys()),
        )

    def validate_event(self, event_type: str, payload: Dict[str, Any]) -> bool:
        """
        Validate an event payload against its JSON schema.
        Priority: Glue (cached) -> local built-in -> unknown (allowed, logged).
        Never raises — all exceptions are caught and logged.
        """
        import jsonschema

        schema = self._get_schema_for_validation(event_type)
        if schema is None:
            logger.warning(
                "schema_not_found_skipping_validation", event_type=event_type
            )
            return True

        try:
            jsonschema.validate(instance=payload, schema=schema)
            return True
        except jsonschema.ValidationError as exc:
            logger.error(
                "event_schema_validation_failed",
                event_type=event_type,
                error=exc.message,
                path=list(exc.absolute_path),
            )
            return False
        except Exception as exc:
            logger.error(
                "event_schema_validation_error",
                event_type=event_type,
                error=str(exc),
                exc_info=True,
            )
            return False

    def register_schema(
        self,
        event_type: str,
        schema: Optional[Dict[str, Any]] = None,
        compatibility: str = "BACKWARD",
    ) -> Optional[str]:
        if self._glue is None:
            logger.warning(
                "schema_registration_skipped_no_glue_client", event_type=event_type
            )
            return None

        if schema is None:
            schema = self._local_schemas.get(event_type)
            if schema is None:
                raise ValueError(f"No built-in schema for event_type={event_type!r}")

        from botocore.exceptions import ClientError

        schema_definition = json.dumps(schema)
        try:
            response = self._glue.create_schema(
                RegistryId={"RegistryName": self.registry_name},
                SchemaName=event_type,
                DataFormat="JSON",
                Compatibility=compatibility,
                SchemaDefinition=schema_definition,
            )
            arn = response["SchemaArn"]
            self._cache.pop(event_type, None)
            return arn
        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            if error_code == "AlreadyExistsException":
                response = self._glue.register_schema_version(
                    SchemaId={
                        "RegistryName": self.registry_name,
                        "SchemaName": event_type,
                    },
                    SchemaDefinition=schema_definition,
                )
                self._cache.pop(event_type, None)
                return response["SchemaArn"]
            logger.error(
                "schema_registration_failed",
                event_type=event_type,
                error=str(exc),
                error_code=error_code,
            )
            raise

    def get_latest_schema(self, event_type: str) -> Optional[Dict[str, Any]]:
        if self._glue is None:
            return None

        cached = self._cache.get(event_type)
        if cached and not cached.is_expired():
            return {"schema": cached.schema, "arn": cached.arn}

        try:
            response = self._glue.get_schema_version(
                SchemaId={"RegistryName": self.registry_name, "SchemaName": event_type},
                SchemaVersionNumber={"LatestVersion": True},
            )
            schema_definition = json.loads(response["SchemaDefinition"])
            arn = response["SchemaArn"]
            self._cache[event_type] = CachedSchema(
                schema=schema_definition,
                arn=arn,
                fetched_at=time.monotonic(),
                ttl_seconds=self.cache_ttl,
            )
            return {"schema": schema_definition, "arn": arn}
        except Exception as exc:
            logger.error("schema_fetch_failed", event_type=event_type, error=str(exc))
            return None

    def _get_schema_for_validation(self, event_type: str) -> Optional[Dict[str, Any]]:
        remote = self.get_latest_schema(event_type)
        if remote:
            return remote["schema"]

        local = self._local_schemas.get(event_type)
        if local:
            logger.debug("using_local_schema", event_type=event_type)
            return local
        return None


# Process-lifetime singleton — constructing GlueSchemaRegistryClient calls
# boto3.client("glue", ...), which resolves the AWS credential/config chain
# (reads ~/.aws/config, env vars, botocore service-model JSON) via blocking
# file I/O. Building this once at startup (see app/main.py's lifespan) avoids
# paying that cost on every payment request.
_schema_registry: Optional[GlueSchemaRegistryClient] = None


def init_schema_registry(registry_name: str, region_name: str = "us-east-1") -> None:
    global _schema_registry
    _schema_registry = GlueSchemaRegistryClient(
        registry_name=registry_name, region_name=region_name
    )


def get_schema_registry() -> Optional[GlueSchemaRegistryClient]:
    return _schema_registry
