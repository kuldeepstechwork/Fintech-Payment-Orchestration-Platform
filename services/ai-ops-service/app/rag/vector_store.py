"""
RAG vector store initialization.
Indexes: runbooks, architecture docs, past incident reports, ADRs.

Uses Qdrant as vector store (deployed in K8s alongside the service).
Embedding model: OpenAI text-embedding-3-small (1536 dimensions).
"""
from langchain_openai import OpenAIEmbeddings
from langchain_qdrant import QdrantVectorStore
from langchain_core.documents import Document
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams
import structlog
import os

logger = structlog.get_logger(__name__)
COLLECTION_NAME = "payment_platform_kb"
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")

_vector_store: QdrantVectorStore = None


async def initialize_vector_store():
    """Initialize Qdrant and index knowledge base documents."""
    global _vector_store
    
    client = QdrantClient(url=QDRANT_URL)
    embeddings = OpenAIEmbeddings(
        model="text-embedding-3-small",
        api_key=os.environ.get("OPENAI_API_KEY"),
    )

    # Create collection if not exists
    collections = [c.name for c in client.get_collections().collections]
    if COLLECTION_NAME not in collections:
        client.create_collection(
            COLLECTION_NAME,
            vectors_config=VectorParams(size=1536, distance=Distance.COSINE),
        )
        await _index_knowledge_base(client, embeddings)

    _vector_store = QdrantVectorStore(
        client=client,
        collection_name=COLLECTION_NAME,
        embedding=embeddings,
    )
    logger.info("vector_store_initialized", collection=COLLECTION_NAME)


async def _index_knowledge_base(client: QdrantClient, embeddings: OpenAIEmbeddings):
    """Index runbooks and incident reports into vector store."""
    documents = [
        Document(
            page_content="Stripe Gateway Timeout Runbook: When stripe latency exceeds 10s, circuit breaker will open after 5 failures. Route traffic to Adyen. Check Stripe status page. If Stripe is down, activate manual routing override.",
            metadata={"source": "runbook", "title": "stripe-timeout-runbook", "type": "runbook"},
        ),
        Document(
            page_content="Payment Service High CPU Incident 2024-01-10: Root cause was retry storm from Stripe degradation. Circuit breaker was not tuned correctly. Resolution: Reduced retry count from 5 to 3, added jitter to backoff. Prevention: Monitor Stripe latency P99 > 1s as early warning.",
            metadata={"source": "incident", "title": "2024-01-10-payment-cpu-spike", "type": "incident"},
        ),
        Document(
            page_content="Database Connection Pool Exhaustion: When PgBouncer shows connection queue > 50, scale payment-service replicas down to reduce DB pressure. Root cause: connection leak in asyncpg if exceptions not handled. Fix: ensure session.close() in finally block.",
            metadata={"source": "runbook", "title": "db-connection-exhaustion", "type": "runbook"},
        ),
        Document(
            page_content="Kafka Consumer Lag Alert: High consumer lag on payment.events means settlement service is falling behind. Scale settlement-service pods. If lag > 100k messages, increase partition count and consumer group size.",
            metadata={"source": "runbook", "title": "kafka-consumer-lag", "type": "runbook"},
        ),
    ]

    from langchain_qdrant import QdrantVectorStore
    QdrantVectorStore.from_documents(
        documents=documents,
        embedding=embeddings,
        url=QDRANT_URL,
        collection_name=COLLECTION_NAME,
    )
    logger.info("knowledge_base_indexed", doc_count=len(documents))


def get_vector_store() -> QdrantVectorStore:
    return _vector_store
