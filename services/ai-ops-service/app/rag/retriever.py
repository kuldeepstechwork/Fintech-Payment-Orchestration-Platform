"""RAG retrieval for operational context."""

from typing import List
from langchain_core.documents import Document
from app.rag.vector_store import get_vector_store
import structlog

logger = structlog.get_logger(__name__)


async def retrieve_context(query: str, top_k: int = 5) -> List[Document]:
    """Semantic search over operational knowledge base."""
    store = get_vector_store()
    if not store:
        logger.warning("vector_store_not_initialized")
        return []
    docs = store.similarity_search(query, k=top_k)
    logger.info("rag_retrieval", query=query[:100], results=len(docs))
    return docs
