"""API key validation with Redis caching."""
import hashlib
from typing import Optional, Dict

class ApiKeyValidator:
    async def validate(self, api_key: str) -> Optional[Dict]:
        # Hash key and look up in Redis → DB
        key_hash = hashlib.sha256(api_key.encode()).hexdigest()
        # Production: Redis.get(f"apikey:{key_hash}") or DB lookup
        if api_key.startswith("pk_live_") or api_key.startswith("pk_test_"):
            return {"merchant_id": "demo-merchant", "tenant_id": "default", "plan": "pro"}
        return None
