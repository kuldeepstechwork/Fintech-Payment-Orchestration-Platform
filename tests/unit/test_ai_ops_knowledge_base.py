"""
Unit tests for AI Ops knowledge base ingestion (Finding 7.2): real docs/
ingestion (not 4 hardcoded strings) and hash-based re-index skipping.
"""
import sys
import os
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../services/ai-ops-service"))

import pytest
from app.rag.vector_store import load_docs_from_disk, _sync_knowledge_base, _content_hash

REPO_DOCS_DIR = Path(__file__).resolve().parents[2] / "docs"


class TestLoadDocsFromDisk:
    def test_ingests_real_repo_docs_not_hardcoded_strings(self):
        documents = load_docs_from_disk(REPO_DOCS_DIR)
        assert len(documents) > 20  # 21 markdown files, several chunks each

        titles = {d.metadata["title"] for d in documents}
        assert "architecture/ARCHITECTURE_REVIEW.md" in titles
        assert "security/istio-mtls-runbook.md" in titles

    def test_every_chunk_has_a_content_hash_matching_its_source_file(self):
        documents = load_docs_from_disk(REPO_DOCS_DIR)
        review_chunks = [d for d in documents if d.metadata["title"] == "architecture/ARCHITECTURE_REVIEW.md"]
        assert review_chunks
        expected_hash = _content_hash((REPO_DOCS_DIR / "architecture/ARCHITECTURE_REVIEW.md").read_text())
        assert all(d.metadata["content_hash"] == expected_hash for d in review_chunks)

    def test_missing_directory_returns_empty_list(self, tmp_path):
        assert load_docs_from_disk(tmp_path / "does-not-exist") == []


@pytest.mark.asyncio
class TestSyncSkipsUnchangedFiles:
    async def test_unchanged_file_is_not_re_embedded(self, monkeypatch, tmp_path):
        doc_file = tmp_path / "runbook.md"
        doc_file.write_text("# Runbook\nSome content.")

        monkeypatch.setattr("app.rag.vector_store.KNOWLEDGE_BASE_DIR", tmp_path)

        existing_hash = _content_hash(doc_file.read_text())
        fake_client = MagicMock()
        fake_client.scroll.return_value = (
            [MagicMock(payload={"metadata": {"title": "runbook.md", "content_hash": existing_hash}})],
            None,
        )

        from_documents_mock = MagicMock()
        monkeypatch.setattr(
            "app.rag.vector_store.QdrantVectorStore.from_documents", from_documents_mock
        )

        await _sync_knowledge_base(fake_client, embeddings=MagicMock())

        from_documents_mock.assert_not_called()
        fake_client.delete.assert_not_called()

    async def test_changed_file_is_re_embedded_and_old_points_deleted(self, monkeypatch, tmp_path):
        doc_file = tmp_path / "runbook.md"
        doc_file.write_text("# Runbook\nUpdated content.")

        monkeypatch.setattr("app.rag.vector_store.KNOWLEDGE_BASE_DIR", tmp_path)

        stale_hash = "stale-hash-does-not-match"
        fake_client = MagicMock()
        fake_client.scroll.return_value = (
            [MagicMock(payload={"metadata": {"title": "runbook.md", "content_hash": stale_hash}})],
            None,
        )

        from_documents_mock = MagicMock()
        monkeypatch.setattr(
            "app.rag.vector_store.QdrantVectorStore.from_documents", from_documents_mock
        )

        await _sync_knowledge_base(fake_client, embeddings=MagicMock())

        fake_client.delete.assert_called_once()
        from_documents_mock.assert_called_once()
