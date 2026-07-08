"""
AWS Glue Schema Registry client for Kafka event schema governance.

Responsibilities:
- Register JSON schemas for all payment event types
- Validate event payloads against their registered schema before publishing
- Cache schema lookups to avoid per-message API calls on hot paths
- Enforce backward compatibility so consumers can always read older events

Schema compatibility modes:
- BACKWARD: consumers using the new schema can read events produced with the old schema
- FORWARD:  consumers using the old schema can read events produced with the new schema
- FULL:     both BACKWARD and FORWARD (strictest, recommended for fintech)

We use BACKWARD compatibility by default. This means:
- Producers can ADD optional new fields (consumers ignore unknown fields)
- Producers CANNOT remove required fields (consumers would break)
- Producers CANNOT change field types

Cache behavior:
- Schemas are cached in-process with a 5-minute TTL
- The cache key is the event_type string (e.g., "PaymentInitiated")
- On cache miss, the Glue API is called and the result is stored
- On Glue API failure, the caller falls back to unvalidated publish (logged)
"""

import json
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

import boto3
import jsonschema
import structlog
from botocore.exceptions import BotoCoreError, ClientError

logger = structlog.get_logger(__name__)

# ─── SCHEMA DEFINITIONS ───────────────────────────────────────────────────────
# Canonical JSON Schema definitions for all payment event types.
# These are the source of truth. The same schemas are registered in Glue.

PAYMENT_EVENT_SCHEMAS: Dict[str, Dict[str, Any]] = {
    "PaymentInitiated": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentInitiated",
        "description": "Fired when a payment request is received and validated",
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
            "payment_id": {
                "type": "string",
                "format": "uuid",
                "description": "Globally unique payment identifier (UUID v4)",
            },
            "merchant_id": {
                "type": "string",
                "description": "Merchant identifier",
            },
            "tenant_id": {
                "type": "string",
                "description": "Multi-tenant identifier (e.g. enterprise customer)",
            },
            "amount": {
                "type": "integer",
                "minimum": 1,
                "description": "Payment amount in minor currency units (e.g. cents)",
            },
            "currency": {
                "type": "string",
                "pattern": "^[A-Z]{3}$",
                "description": "ISO 4217 currency code (e.g. USD, EUR, GBP)",
            },
            "idempotency_key": {
                "type": "string",
                "minLength": 1,
                "description": "Caller-provided idempotency key for deduplication",
            },
            "initiated_at": {
                "type": "string",
                "format": "date-time",
                "description": "ISO 8601 UTC timestamp when the payment was initiated",
            },
            "schema_version": {
                "type": "string",
                "description": "Schema version string (e.g. '1.0.0')",
            },
            "metadata": {
                "type": "object",
                "description": "Optional arbitrary merchant-provided metadata",
            },
        },
        "additionalProperties": False,
    },
    "PaymentAuthorized": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentAuthorized",
        "description": "Fired when a payment is successfully authorized by the gateway",
        "type": "object",
        "required": [
            "payment_id",
            "gateway",
            "authorization_id",
            "authorized_at",
            "schema_version",
        ],
        "properties": {
            "payment_id": {
                "type": "string",
                "format": "uuid",
            },
            "gateway": {
                "type": "string",
                "enum": ["stripe", "adyen", "braintree"],
                "description": "Payment gateway that authorized the transaction",
            },
            "authorization_id": {
                "type": "string",
                "description": "Gateway-assigned authorization code",
            },
            "authorized_at": {
                "type": "string",
                "format": "date-time",
            },
            "schema_version": {
                "type": "string",
            },
            "gateway_response_code": {
                "type": "string",
                "description": "Raw response code from the gateway (optional)",
            },
        },
        "additionalProperties": False,
    },
    "PaymentCaptured": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentCaptured",
        "description": "Fired when authorized funds are captured (settlement triggered)",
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
            "payment_id": {
                "type": "string",
                "format": "uuid",
            },
            "merchant_id": {
                "type": "string",
            },
            "tenant_id": {
                "type": "string",
            },
            "amount": {
                "type": "integer",
                "minimum": 1,
                "description": "Captured amount in minor currency units",
            },
            "currency": {
                "type": "string",
                "pattern": "^[A-Z]{3}$",
            },
            "gateway": {
                "type": "string",
                "enum": ["stripe", "adyen", "braintree"],
            },
            "captured_at": {
                "type": "string",
                "format": "date-time",
            },
            "schema_version": {
                "type": "string",
            },
        },
        "additionalProperties": False,
    },
    "PaymentFailed": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "PaymentFailed",
        "description": "Fired when a payment fails at any stage",
        "type": "object",
        "required": [
            "payment_id",
            "failure_reason",
            "failure_code",
            "failed_at",
            "schema_version",
        ],
        "properties": {
            "payment_id": {
                "type": "string",
                "format": "uuid",
            },
            "failure_reason": {
                "type": "string",
                "description": "Human-readable failure reason",
            },
            "failure_code": {
                "type": "string",
                "description": "Machine-readable failure code (e.g. INSUFFICIENT_FUNDS, DECLINED)",
            },
            "failed_at": {
                "type": "string",
                "format": "date-time",
            },
            "schema_version": {
                "type": "string",
            },
            "gateway": {
                "type": "string",
                "enum": ["stripe", "adyen", "braintree"],
                "description": "Gateway that returned the failure (optional)",
            },
            "gateway_error_code": {
                "type": "string",
                "description": "Raw error code from gateway (optional)",
            },
            "retryable": {
                "type": "boolean",
                "description": "Whether the failure is retryable",
            },
        },
        "additionalProperties": False,
    },
    "SettlementBatchCreated": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "SettlementBatchCreated",
        "description": "Fired when a settlement batch is created for end-of-day processing",
        "type": "object",
        "required": [
            "batch_id",
            "merchant_id",
            "total_amount",
            "currency",
            "payment_count",
            "created_at",
            "schema_version",
        ],
        "properties": {
            "batch_id": {
                "type": "string",
                "format": "uuid",
                "description": "Unique settlement batch identifier",
            },
            "merchant_id": {
                "type": "string",
            },
            "tenant_id": {
                "type": "string",
            },
            "total_amount": {
                "type": "integer",
                "minimum": 1,
                "description": "Total settlement amount in minor currency units",
            },
            "currency": {
                "type": "string",
                "pattern": "^[A-Z]{3}$",
            },
            "payment_count": {
                "type": "integer",
                "minimum": 1,
                "description": "Number of payments included in this batch",
            },
            "created_at": {
                "type": "string",
                "format": "date-time",
            },
            "schema_version": {
                "type": "string",
            },
            "settlement_date": {
                "type": "string",
                "format": "date",
                "description": "Target settlement date (YYYY-MM-DD)",
            },
        },
        "additionalProperties": False,
    },
    "NotificationSent": {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "NotificationSent",
        "description": "Fired when a payment notification is successfully sent to the recipient",
        "type": "object",
        "required": [
            "notification_id",
            "payment_id",
            "channel",
            "recipient",
            "sent_at",
            "schema_version",
        ],
        "properties": {
            "notification_id": {
                "type": "string",
                "format": "uuid",
            },
            "payment_id": {
                "type": "string",
                "format": "uuid",
            },
            "channel": {
                "type": "string",
                "enum": ["email", "sms", "webhook", "push"],
                "description": "Delivery channel for the notification",
            },
            "recipient": {
                "type": "string",
                "description": "Recipient address (email, phone, webhook URL)",
            },
            "sent_at": {
                "type": "string",
                "format": "date-time",
            },
            "schema_version": {
                "type": "string",
            },
            "template_id": {
                "type": "string",
                "description": "Notification template used (optional)",
            },
            "delivery_id": {
                "type": "string",
                "description": "Provider-assigned delivery identifier (optional)",
            },
        },
        "additionalProperties": False,
    },
}


@dataclass
class CachedSchema:
    """An in-memory cached schema entry with TTL."""

    schema: Dict[str, Any]
    arn: str
    fetched_at: float
    ttl_seconds: float = 300.0  # 5 minutes

    def is_expired(self) -> bool:
        return (time.monotonic() - self.fetched_at) > self.ttl_seconds


class GlueSchemaRegistryClient:
    """
    AWS Glue Schema Registry client for payment event schema governance.

    Features:
    - validate_event(): validate a payload dict against its registered JSON schema
    - register_schema(): register or update a schema in Glue (idempotent)
    - get_latest_schema(): fetch latest schema version with in-memory TTL cache

    Thread safety: the in-memory cache (_cache) is a plain dict. For
    multi-threaded environments, use a threading.Lock around cache writes.
    For async services, the GIL protects dict operations sufficiently.

    Args:
        registry_name: AWS Glue registry name (e.g. "prod-payment-events-registry")
        region_name:   AWS region where the registry lives
        cache_ttl:     Schema cache TTL in seconds (default 300 = 5 minutes)
    """

    def __init__(
        self,
        registry_name: str,
        region_name: str = "us-east-1",
        cache_ttl: float = 300.0,
    ) -> None:
        self.registry_name = registry_name
        self.region_name = region_name
        self.cache_ttl = cache_ttl

        self._glue = boto3.client("glue", region_name=region_name)
        self._cache: Dict[str, CachedSchema] = {}

        # Pre-load local schemas for fast offline validation
        self._local_schemas = PAYMENT_EVENT_SCHEMAS

        logger.info(
            "schema_registry_client_initialized",
            registry=registry_name,
            region=region_name,
            cache_ttl_seconds=cache_ttl,
            local_schemas=list(self._local_schemas.keys()),
        )

    # ─── PUBLIC API ──────────────────────────────────────────────────────────

    def validate_event(self, event_type: str, payload: Dict[str, Any]) -> bool:
        """
        Validate an event payload against its JSON schema.

        Validation strategy:
        1. Try to fetch the schema from Glue (with cache)
        2. If Glue is unavailable, fall back to the local hardcoded schema
        3. If no schema is known for this event_type, log a warning and return True
           (unknown event types are not blocked — add schemas to PAYMENT_EVENT_SCHEMAS)

        Args:
            event_type: Event type name, e.g. "PaymentInitiated"
            payload:    Dict to validate

        Returns:
            True if valid, False if validation fails.

        Raises:
            Never raises. All exceptions are caught and logged.
        """
        schema = self._get_schema_for_validation(event_type)

        if schema is None:
            logger.warning(
                "schema_not_found_skipping_validation",
                event_type=event_type,
            )
            return True

        try:
            jsonschema.validate(instance=payload, schema=schema)
            logger.debug("event_schema_valid", event_type=event_type)
            return True
        except jsonschema.ValidationError as exc:
            logger.error(
                "event_schema_validation_failed",
                event_type=event_type,
                error=exc.message,
                path=list(exc.absolute_path),
                invalid_value=repr(exc.instance),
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
    ) -> str:
        """
        Register or update a schema in AWS Glue Schema Registry.

        If schema is None, uses the built-in schema from PAYMENT_EVENT_SCHEMAS.
        This method is idempotent — calling it on an existing schema creates
        a new version if the schema has changed, or is a no-op if unchanged.

        Args:
            event_type:    Schema name in Glue (e.g. "PaymentInitiated")
            schema:        JSON Schema dict. Defaults to built-in schema.
            compatibility: Glue compatibility mode. Default "BACKWARD".

        Returns:
            The ARN of the registered schema.

        Raises:
            ValueError: if event_type is unknown and schema is not provided.
            ClientError: if the Glue API call fails.
        """
        if schema is None:
            schema = self._local_schemas.get(event_type)
            if schema is None:
                raise ValueError(
                    f"No built-in schema for event_type={event_type!r}. "
                    f"Provide a schema dict or add it to PAYMENT_EVENT_SCHEMAS."
                )

        schema_definition = json.dumps(schema)

        try:
            response = self._glue.create_schema(
                RegistryId={"RegistryName": self.registry_name},
                SchemaName=event_type,
                DataFormat="JSON",
                Compatibility=compatibility,
                SchemaDefinition=schema_definition,
                Description=schema.get("description", f"Schema for {event_type}"),
            )
            arn = response["SchemaArn"]
            logger.info(
                "schema_registered",
                event_type=event_type,
                arn=arn,
                compatibility=compatibility,
            )
            # Invalidate cache so next validation fetches the new version
            self._cache.pop(event_type, None)
            return arn

        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            if error_code == "AlreadyExistsException":
                # Schema exists — register a new version
                return self._register_schema_version(event_type, schema_definition)
            logger.error(
                "schema_registration_failed",
                event_type=event_type,
                error=str(exc),
                error_code=error_code,
            )
            raise

    def get_latest_schema(self, event_type: str) -> Optional[Dict[str, Any]]:
        """
        Fetch the latest schema version from Glue, with in-memory TTL caching.

        Cache behavior:
        - Cache hit (not expired): returns cached schema immediately
        - Cache miss or expired: calls Glue API, updates cache, returns schema
        - Glue API error: returns None (caller falls back to local schema)

        Args:
            event_type: Schema name in Glue (e.g. "PaymentCaptured")

        Returns:
            Dict containing {"schema": {...}, "arn": "...", "version": "..."} or None.
        """
        # Check cache first
        cached = self._cache.get(event_type)
        if cached and not cached.is_expired():
            logger.debug("schema_cache_hit", event_type=event_type, arn=cached.arn)
            return {"schema": cached.schema, "arn": cached.arn}

        # Cache miss or expired — fetch from Glue
        logger.debug(
            "schema_cache_miss",
            event_type=event_type,
            expired=cached.is_expired() if cached else False,
        )

        try:
            response = self._glue.get_schema_version(
                SchemaId={
                    "RegistryName": self.registry_name,
                    "SchemaName": event_type,
                },
                SchemaVersionNumber={"LatestVersion": True},
            )

            schema_definition = json.loads(response["SchemaDefinition"])
            arn = response["SchemaArn"]

            # Update cache
            self._cache[event_type] = CachedSchema(
                schema=schema_definition,
                arn=arn,
                fetched_at=time.monotonic(),
                ttl_seconds=self.cache_ttl,
            )

            logger.info(
                "schema_fetched_from_glue",
                event_type=event_type,
                arn=arn,
                version=response.get("VersionNumber"),
            )
            return {"schema": schema_definition, "arn": arn}

        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            logger.error(
                "schema_fetch_failed",
                event_type=event_type,
                error=str(exc),
                error_code=error_code,
            )
            return None
        except (BotoCoreError, Exception) as exc:
            logger.error(
                "schema_fetch_error",
                event_type=event_type,
                error=str(exc),
                exc_info=True,
            )
            return None

    def get_all_local_schemas(self) -> Dict[str, Dict[str, Any]]:
        """Return all built-in schema definitions. Useful for bulk registration."""
        return dict(self._local_schemas)

    def invalidate_cache(self, event_type: Optional[str] = None) -> None:
        """
        Invalidate the schema cache.

        Args:
            event_type: If provided, invalidates only that schema's cache entry.
                        If None, clears the entire cache.
        """
        if event_type:
            removed = self._cache.pop(event_type, None)
            logger.info(
                "schema_cache_invalidated",
                event_type=event_type,
                had_entry=removed is not None,
            )
        else:
            count = len(self._cache)
            self._cache.clear()
            logger.info("schema_cache_cleared", entries_removed=count)

    # ─── PRIVATE HELPERS ─────────────────────────────────────────────────────

    def _get_schema_for_validation(self, event_type: str) -> Optional[Dict[str, Any]]:
        """
        Get the schema to use for validation.
        Priority: Glue (cached) → local built-in → None
        """
        # Try Glue first (uses cache internally)
        remote = self.get_latest_schema(event_type)
        if remote:
            return remote["schema"]

        # Fall back to local built-in schema
        local = self._local_schemas.get(event_type)
        if local:
            logger.warning(
                "using_local_schema_glue_unavailable",
                event_type=event_type,
            )
            return local

        return None

    def _register_schema_version(self, event_type: str, schema_definition: str) -> str:
        """Register a new version of an existing schema in Glue."""
        response = self._glue.register_schema_version(
            SchemaId={
                "RegistryName": self.registry_name,
                "SchemaName": event_type,
            },
            SchemaDefinition=schema_definition,
        )
        arn = response["SchemaArn"]
        version = response.get("VersionNumber")
        logger.info(
            "schema_version_registered",
            event_type=event_type,
            arn=arn,
            version=version,
        )
        # Invalidate cache so consumers pick up the new version
        self._cache.pop(event_type, None)
        return arn
