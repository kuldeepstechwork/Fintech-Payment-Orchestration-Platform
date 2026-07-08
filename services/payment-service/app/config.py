from pydantic_settings import BaseSettings
from typing import List


class Settings(BaseSettings):
    VERSION: str = "1.0.0"
    ENVIRONMENT: str = "development"
    SERVICE_NAME: str = "payment-service"

    # Database
    DATABASE_URL: str = (
        "postgresql+asyncpg://payment_user:password@localhost:5432/payment_db"
    )
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 30

    # Per-merchant-tier connection pool bulkhead (Finding 1.4 — one merchant's
    # traffic spike must not starve other tiers of DB connections).
    DB_POOL_SIZE_ENTERPRISE: int = 50
    DB_MAX_OVERFLOW_ENTERPRISE: int = 20
    DB_POOL_SIZE_PRO: int = 20
    DB_MAX_OVERFLOW_PRO: int = 10
    DB_POOL_SIZE_BASIC: int = 10
    DB_MAX_OVERFLOW_BASIC: int = 5

    # Redis
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_POOL_SIZE: int = 50

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC_PAYMENTS: str = "payment.events"
    KAFKA_CONSUMER_GROUP: str = "payment-service"

    # Gateway credentials (loaded from AWS Secrets Manager in production)
    STRIPE_SECRET_KEY: str = ""
    ADYEN_API_KEY: str = ""
    BRAINTREE_MERCHANT_ID: str = ""

    # JWT
    JWT_SECRET_KEY: str = "dev-secret-change-in-production"
    JWT_ALGORITHM: str = "HS256"

    # Rate limiting
    RATE_LIMIT_DEFAULT_RPM: int = 1000

    # Circuit breaker
    CB_FAILURE_THRESHOLD: int = 5
    CB_TIMEOUT_SECONDS: int = 60
    CB_HALF_OPEN_REQUESTS: int = 3

    # Fraud service — empty means "not configured", saga fails open (see FraudServiceClient)
    FRAUD_SERVICE_URL: str = ""

    # Schema registry (Finding 7.3) — registry name matches
    # infrastructure/terraform/schema-registry.tf's aws_glue_registry.payment_events
    SCHEMA_REGISTRY_NAME: str = ""
    SCHEMA_REGISTRY_REGION: str = "us-east-1"

    ALLOWED_ORIGINS: List[str] = ["*"]

    class Config:
        env_file = ".env"
        case_sensitive = True
