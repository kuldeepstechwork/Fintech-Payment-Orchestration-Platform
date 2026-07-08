"""
PCI DSS v4.0 compliant card fingerprinting using HMAC-SHA256.

WHY NOT SHA-256: Raw SHA-256(PAN) without a key is reversible via rainbow tables
since PANs are only 16 digits with a highly constrained character set.
PCI DSS v4.0 Section 3.5.1 requires keyed hash functions for PAN truncation/hashing.

WHY HMAC-SHA256: Uses a secret key from AWS Secrets Manager.
Without the key, the fingerprint cannot be reversed even with rainbow tables.
The key must be rotated annually (see key_version support below).
"""
import hmac
import hashlib
import base64
import os
import secrets
from typing import Optional
import structlog

logger = structlog.get_logger()

def _get_hmac_key(key_version: int = 1) -> bytes:
    """
    Load HMAC key from environment.
    In production, this comes from AWS Secrets Manager via ExternalSecret.
    Key is base64-encoded 32-byte secret.
    """
    env_var = f"CARD_FINGERPRINT_HMAC_KEY_V{key_version}"
    key_b64 = os.environ.get(env_var) or os.environ.get("CARD_FINGERPRINT_HMAC_KEY")
    if not key_b64:
        raise ValueError(f"HMAC key not configured: {env_var}")
    return base64.b64decode(key_b64)


def generate_card_fingerprint(pan: str, key_version: int = 1) -> str:
    """
    Generate HMAC-SHA256 fingerprint of a PAN.

    Args:
        pan: Primary Account Number (raw digits, no spaces)
        key_version: Key version for rotation support (default: 1)

    Returns:
        Hex string fingerprint (64 chars)

    PCI DSS: The PAN itself is never stored. Only this fingerprint is persisted.
    Use case: velocity checks (has this card been seen before?), deduplication.
    """
    pan_clean = pan.replace(" ", "").replace("-", "")
    if not pan_clean.isdigit() or not (13 <= len(pan_clean) <= 19):
        raise ValueError("Invalid PAN format")

    key = _get_hmac_key(key_version)
    mac = hmac.new(key, pan_clean.encode("ascii"), hashlib.sha256)
    return mac.hexdigest()


def generate_card_fingerprint_with_version(pan: str, key_version: int = 1) -> tuple[str, int]:
    """
    Returns (fingerprint, key_version) for storage with version tracking.
    Enables key rotation without invalidating all existing fingerprints.
    """
    fingerprint = generate_card_fingerprint(pan, key_version)
    return fingerprint, key_version


def verify_card_fingerprint(pan: str, expected_fingerprint: str, key_version: int = 1) -> bool:
    """
    Constant-time comparison to prevent timing attacks.

    Returns True if the PAN matches the stored fingerprint.
    Uses hmac.compare_digest for timing-safe comparison.
    """
    try:
        computed = generate_card_fingerprint(pan, key_version)
        return hmac.compare_digest(computed, expected_fingerprint)
    except Exception as e:
        logger.error("card_fingerprint_verification_error", error=str(e))
        return False


def rotate_fingerprint(
    pan: str,
    old_fingerprint: str,
    old_key_version: int,
    new_key_version: int,
) -> Optional[str]:
    """
    Used during key rotation: verify old fingerprint, generate new one.
    Called by the rotation migration job.

    Returns new fingerprint if old verified, None otherwise.
    """
    if not verify_card_fingerprint(pan, old_fingerprint, old_key_version):
        logger.warning("fingerprint_rotation_verification_failed",
                       old_key_version=old_key_version)
        return None
    return generate_card_fingerprint(pan, new_key_version)
