"""
RAG vector store initialization + knowledge base ingestion (Finding 7.2).

Indexes this repo's own docs/ tree (ADRs, architecture review, runbooks,
scalability/security/reliability design docs) — real content, not a
handful of hardcoded strings. Each markdown file is chunked by heading and
tagged with a content hash; on every startup, only files whose hash changed
since the last sync are re-embedded, so restarts don't burn OpenAI calls
re-indexing unchanged docs. This is the "re-indexes when runbooks are
updated" behavior — update a doc, restart the service, only that doc's
chunks are refreshed.

Falls back to a small hardcoded seed set only if KNOWLEDGE_BASE_DIR isn't
reachable (e.g. a container image that doesn't mount docs/) — never blocks
service startup on a missing directory.

Uses Qdrant as vector store (deployed in K8s alongside the service).
Embedding model: OpenAI text-embedding-3-small (1536 dimensions).
"""

import hashlib
import os
from pathlib import Path
from typing import Dict, List

from langchain_openai import OpenAIEmbeddings
from langchain_qdrant import QdrantVectorStore
from langchain_text_splitters import MarkdownHeaderTextSplitter
from langchain_core.documents import Document
from qdrant_client import QdrantClient
from qdrant_client.models import (
    Distance,
    VectorParams,
    FieldCondition,
    Filter,
    MatchValue,
)
import structlog

logger = structlog.get_logger(__name__)
COLLECTION_NAME = "payment_platform_kb"
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
KNOWLEDGE_BASE_DIR = Path(os.environ.get("KNOWLEDGE_BASE_DIR", "/app/docs"))

HEADERS_TO_SPLIT_ON = [("#", "h1"), ("##", "h2"), ("###", "h3")]

_vector_store: QdrantVectorStore = None

# Last-resort seed content — only used if KNOWLEDGE_BASE_DIR can't be read.
_FALLBACK_SEED_DOCUMENTS = [
    Document(
        page_content="Stripe Gateway Timeout Runbook: When stripe latency exceeds 10s, circuit breaker will open after 5 failures. Route traffic to Adyen. Check Stripe status page. If Stripe is down, activate manual routing override.",
        metadata={
            "source": "fallback_seed",
            "title": "stripe-timeout-runbook",
            "type": "runbook",
        },
    ),
    Document(
        page_content="Payment Service High CPU Incident: Root cause was retry storm from Stripe degradation. Circuit breaker was not tuned correctly. Resolution: Reduced retry count from 5 to 3, added jitter to backoff. Prevention: Monitor Stripe latency P99 > 1s as early warning.",
        metadata={
            "source": "fallback_seed",
            "title": "payment-cpu-spike-incident",
            "type": "incident",
        },
    ),
    Document(
        page_content="Database Connection Pool Exhaustion: When PgBouncer shows connection queue > 50, scale payment-service replicas down to reduce DB pressure. Root cause: connection leak in asyncpg if exceptions not handled. Fix: ensure session.close() in finally block.",
        metadata={
            "source": "fallback_seed",
            "title": "db-connection-exhaustion",
            "type": "runbook",
        },
    ),
    Document(
        page_content="Kafka Consumer Lag Alert: High consumer lag on payment.events means settlement service is falling behind. Scale settlement-service pods. If lag > 100k messages, increase partition count and consumer group size.",
        metadata={
            "source": "fallback_seed",
            "title": "kafka-consumer-lag",
            "type": "runbook",
        },
    ),
]


def _content_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def load_docs_from_disk(base_dir: Path) -> List[Document]:
    """
    Chunk every markdown file under base_dir by heading. Each chunk carries
    the source file's relative path (title) and a hash of the *whole file*
    (not the chunk) so change detection is per-file, not per-chunk.
    """
    if not base_dir.exists():
        return []

    splitter = MarkdownHeaderTextSplitter(
        headers_to_split_on=HEADERS_TO_SPLIT_ON, strip_headers=False
    )
    documents: List[Document] = []
    for path in sorted(base_dir.rglob("*.md")):
        text = path.read_text(encoding="utf-8", errors="ignore")
        if not text.strip():
            continue
        file_hash = _content_hash(text)
        rel_path = str(path.relative_to(base_dir))
        for chunk in splitter.split_text(text):
            documents.append(
                Document(
                    page_content=chunk.page_content,
                    metadata={
                        "source": "docs",
                        "title": rel_path,
                        "type": path.parent.name,
                        "content_hash": file_hash,
                    },
                )
            )
    return documents


async def initialize_vector_store():
    """Initialize Qdrant and sync the knowledge base (index new/changed docs)."""
    global _vector_store

    client = QdrantClient(url=QDRANT_URL)
    embeddings = OpenAIEmbeddings(
        model="text-embedding-3-small",
        api_key=os.environ.get("OPENAI_API_KEY"),
    )

    collections = [c.name for c in client.get_collections().collections]
    if COLLECTION_NAME not in collections:
        client.create_collection(
            COLLECTION_NAME,
            vectors_config=VectorParams(size=1536, distance=Distance.COSINE),
        )

    await _sync_knowledge_base(client, embeddings)

    _vector_store = QdrantVectorStore(
        client=client,
        collection_name=COLLECTION_NAME,
        embedding=embeddings,
    )
    logger.info("vector_store_initialized", collection=COLLECTION_NAME)


async def _sync_knowledge_base(
    client: QdrantClient, embeddings: OpenAIEmbeddings
) -> None:
    """Re-index only the files whose content hash changed since the last sync."""
    documents = load_docs_from_disk(KNOWLEDGE_BASE_DIR)
    if not documents:
        logger.warning(
            "knowledge_base_dir_unavailable_using_fallback_seed",
            path=str(KNOWLEDGE_BASE_DIR),
        )
        documents = _FALLBACK_SEED_DOCUMENTS

    existing_hashes = _existing_file_hashes(client)

    changed_titles = set()
    to_index: List[Document] = []
    for doc in documents:
        title = doc.metadata["title"]
        content_hash = doc.metadata.get("content_hash")
        if content_hash and existing_hashes.get(title) == content_hash:
            continue  # unchanged since last sync — skip re-embedding
        changed_titles.add(title)
        to_index.append(doc)

    if not to_index:
        logger.info("knowledge_base_up_to_date", doc_count=len(documents))
        return

    for title in changed_titles:
        client.delete(
            collection_name=COLLECTION_NAME,
            points_selector=Filter(
                must=[
                    FieldCondition(key="metadata.title", match=MatchValue(value=title))
                ]
            ),
        )

    QdrantVectorStore.from_documents(
        documents=to_index,
        embedding=embeddings,
        url=QDRANT_URL,
        collection_name=COLLECTION_NAME,
    )
    logger.info(
        "knowledge_base_indexed",
        changed_files=len(changed_titles),
        chunks_indexed=len(to_index),
        total_files=len({d.metadata["title"] for d in documents}),
    )


def _existing_file_hashes(client: QdrantClient) -> Dict[str, str]:
    """Scroll the collection and build {title: content_hash} for change detection."""
    hashes: Dict[str, str] = {}
    try:
        offset = None
        while True:
            points, offset = client.scroll(
                collection_name=COLLECTION_NAME,
                with_payload=True,
                with_vectors=False,
                limit=256,
                offset=offset,
            )
            for point in points:
                metadata = (point.payload or {}).get("metadata", {})
                title = metadata.get("title")
                content_hash = metadata.get("content_hash")
                if title and content_hash:
                    hashes[title] = content_hash
            if offset is None:
                break
    except Exception as e:
        logger.warning("knowledge_base_hash_scroll_failed", error=str(e))
    return hashes


def get_vector_store() -> QdrantVectorStore:
    return _vector_store
