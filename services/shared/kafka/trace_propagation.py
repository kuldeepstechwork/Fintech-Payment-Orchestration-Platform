"""
OpenTelemetry W3C TraceContext propagation through Kafka message headers.

Problem: HTTP request trace context (traceparent header) is lost when the
request becomes a Kafka message. Without this module, you cannot correlate
a payment's lifecycle across services in Jaeger.

Solution:
- Producer: inject current trace context into Kafka message headers
- Debezium: stores headers in outbox_events.kafka_headers, forwards to Kafka
- Consumer: extract trace context, start a CHILD span linked to producer trace

This creates a connected trace: HTTP request → Outbox write → Kafka event → Consumer
visible as a single distributed trace in Jaeger.

Trace propagation flow:
    1. HTTP handler receives request with traceparent header
    2. OTel SDK automatically creates a span for the HTTP request
    3. Before writing to DB outbox, call inject_trace_context() to capture
       the current span context as a dict: {"traceparent": "00-abc-def-01"}
    4. Store dict as JSONB in outbox_events.kafka_headers
    5. Debezium reads the outbox row and attaches kafka_headers as Kafka msg headers
    6. Kafka consumer calls extract_trace_context(msg.headers)
    7. Consumer starts a new CHILD span using the extracted context
    8. Jaeger shows HTTP span → Consumer span as a single connected trace
"""

from contextlib import contextmanager
from typing import Dict, Generator, List, Optional, Tuple

import structlog
from opentelemetry import context, trace
from opentelemetry.context import Context
from opentelemetry.propagate import extract, inject
from opentelemetry.trace import SpanKind

logger = structlog.get_logger(__name__)

tracer = trace.get_tracer(__name__)


class KafkaHeadersCarrier:
    """
    Adapter between OpenTelemetry TextMapPropagator and Kafka message headers.

    Kafka headers are List[Tuple[str, bytes]] — a list of (key, value) pairs
    where both key and value are bytes or strings.

    OTel propagators expect a dict-like object with get(), set(), and keys()
    methods operating on strings.

    This carrier bridges those two formats in both directions.
    """

    def __init__(self, headers: Optional[List[Tuple[str, bytes]]] = None):
        self._headers: Dict[str, str] = {}
        if headers:
            for key, value in headers:
                try:
                    str_key = (
                        key.decode("utf-8") if isinstance(key, bytes) else str(key)
                    )
                    str_val = (
                        value.decode("utf-8")
                        if isinstance(value, bytes)
                        else str(value)
                    )
                    self._headers[str_key] = str_val
                except Exception as exc:
                    logger.warning(
                        "kafka_header_decode_failed",
                        key=repr(key),
                        error=str(exc),
                    )

    def get(self, key: str) -> Optional[str]:
        """Return header value by name, case-insensitive lookup."""
        # W3C traceparent is case-insensitive; try exact then lowercase
        return self._headers.get(key) or self._headers.get(key.lower())

    def keys(self) -> List[str]:
        """Return all header names."""
        return list(self._headers.keys())

    def set(self, key: str, value: str) -> None:
        """Set a header value. Called by OTel inject()."""
        self._headers[key] = value

    def to_kafka_headers(self) -> List[Tuple[str, bytes]]:
        """
        Convert back to Kafka-native header format.
        Use this when producing to Kafka directly (not via outbox).
        """
        return [(k, v.encode("utf-8")) for k, v in self._headers.items()]

    def to_dict(self) -> Dict[str, str]:
        """
        Convert to plain string dict.
        Use this for JSON/JSONB storage in outbox_events.kafka_headers.
        """
        return dict(self._headers)


def inject_trace_context() -> Dict[str, str]:
    """
    Capture the current OpenTelemetry span context as a plain dict.

    Returns a dict like:
        {
            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "tracestate": ""
        }

    Returns an empty dict if there is no active span (e.g., in background jobs
    that were not initiated by an instrumented HTTP request).

    Usage — call this when writing an outbox record:

        async def write_outbox(conn, event_type, payload):
            kafka_headers = inject_trace_context()   # capture span here
            await conn.execute(
                "INSERT INTO outbox_events (event_type, payload, kafka_headers) "
                "VALUES ($1, $2, $3)",
                event_type, json.dumps(payload), json.dumps(kafka_headers)
            )

    The JSONB value is stored in the DB and Debezium forwards it as Kafka
    message headers automatically via the outbox transform configuration.
    """
    carrier = KafkaHeadersCarrier()
    inject(carrier)
    headers = carrier.to_dict()

    if not headers:
        logger.debug("inject_trace_context: no active span, returning empty headers")
    else:
        span = trace.get_current_span()
        ctx = span.get_span_context()
        logger.debug(
            "inject_trace_context",
            trace_id=format(ctx.trace_id, "032x") if ctx.is_valid else "none",
            span_id=format(ctx.span_id, "016x") if ctx.is_valid else "none",
        )

    return headers


def extract_trace_context(
    kafka_headers: Optional[List[Tuple[str, bytes]]],
) -> Context:
    """
    Restore an OpenTelemetry trace context from Kafka message headers.

    Returns an OTel Context object containing the producer's span context.
    If headers are missing or invalid, returns the current context (which
    may be an empty/background context).

    Usage — call this at the start of a Kafka consumer:

        async def on_message(msg):
            producer_ctx = extract_trace_context(msg.headers)
            with tracer.start_as_current_span(
                "payment.process",
                context=producer_ctx,
                kind=SpanKind.CONSUMER,
            ):
                await process(msg)

    The resulting span will appear in Jaeger as a child of the producer's
    HTTP request span, giving full end-to-end visibility.
    """
    if not kafka_headers:
        logger.debug(
            "extract_trace_context: no headers provided, using current context"
        )
        return context.get_current()

    carrier = KafkaHeadersCarrier(kafka_headers)
    extracted = extract(carrier)

    # Log the extracted trace ID for debugging (never log full traceparent in prod logs)
    extracted_span = trace.get_current_span(extracted)
    ctx_ref = extracted_span.get_span_context()
    if ctx_ref and ctx_ref.is_valid:
        logger.debug(
            "extract_trace_context: restored producer context",
            trace_id=format(ctx_ref.trace_id, "032x"),
        )
    else:
        logger.debug("extract_trace_context: no valid span context in headers")

    return extracted


@contextmanager
def create_consumer_span(
    operation_name: str,
    kafka_headers: Optional[List[Tuple[str, bytes]]],
    topic: str,
    partition: int = 0,
    offset: int = 0,
    extra_attributes: Optional[Dict[str, str]] = None,
) -> Generator:
    """
    Context manager that creates a CONSUMER span linked to the producer's trace.

    The span is started as a CHILD of the extracted producer context, so it
    appears in the same distributed trace in Jaeger rather than as an orphan.

    OTel semantic conventions for messaging:
    https://opentelemetry.io/docs/specs/semconv/messaging/kafka/

    Args:
        operation_name: Span name, e.g. "settlement.process" or "notification.send"
        kafka_headers:  Message headers from the Kafka consumer (msg.headers)
        topic:          Kafka topic name
        partition:      Kafka partition number
        offset:         Kafka message offset
        extra_attributes: Additional span attributes to attach

    Usage:

        async def on_settlement_event(msg: ConfluentMessage):
            with create_consumer_span(
                "settlement.process",
                msg.headers(),
                msg.topic(),
                msg.partition(),
                msg.offset(),
            ) as span:
                span.set_attribute("settlement.batch_id", payload["batch_id"])
                await process_settlement(payload)

    The span will appear in Jaeger under the same trace as the original
    HTTP request that triggered the event, giving full end-to-end visibility:

        [HTTP POST /payments/capture]
            └── [outbox.write]
                    └── [Debezium CDC → Kafka]
                            └── [settlement.process]  ← this span
    """
    producer_context = extract_trace_context(kafka_headers)

    attributes = {
        "messaging.system": "kafka",
        "messaging.destination.name": topic,
        "messaging.destination.kind": "topic",
        "messaging.kafka.destination.partition": partition,
        "messaging.kafka.message.offset": offset,
        "messaging.operation": "process",
    }
    if extra_attributes:
        attributes.update(extra_attributes)

    with tracer.start_as_current_span(
        operation_name,
        context=producer_context,
        kind=SpanKind.CONSUMER,
        attributes=attributes,
    ) as span:
        logger.info(
            "kafka_consumer_span_started",
            operation=operation_name,
            topic=topic,
            partition=partition,
            offset=offset,
        )
        try:
            yield span
        except Exception as exc:
            span.record_exception(exc)
            span.set_status(trace.StatusCode.ERROR, str(exc))
            logger.error(
                "kafka_consumer_span_error",
                operation=operation_name,
                topic=topic,
                error=str(exc),
                exc_info=True,
            )
            raise
        finally:
            logger.info(
                "kafka_consumer_span_finished",
                operation=operation_name,
                topic=topic,
                partition=partition,
                offset=offset,
            )


def headers_from_dict(headers_dict: Dict[str, str]) -> List[Tuple[str, bytes]]:
    """
    Convert a stored JSONB headers dict back to Kafka header tuples.

    Use this in producers that read from the outbox table and need to
    attach the stored trace headers to the Kafka message they produce.

    Example (Debezium-less manual relay):

        row = await conn.fetchrow("SELECT * FROM outbox_events WHERE id = $1", event_id)
        kafka_headers = headers_from_dict(row["kafka_headers"] or {})
        await producer.produce(
            topic=row["event_type"],
            value=row["payload"],
            headers=kafka_headers,
        )
    """
    return [(k, v.encode("utf-8")) for k, v in headers_dict.items()]
