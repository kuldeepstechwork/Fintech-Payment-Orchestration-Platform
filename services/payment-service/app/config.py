from pydantic_settings import BaseSettings
from typing import List


class Settings(BaseSettings):
    VERSION: str = "1.0.0"
    ENVIRONMENT: str = "development"
    SERVICE_NAME: str = "payment-service"

    # Database
    DATABASE_URL: str = "postgresql+asyncpg://payment_user:password@localhost:5432/payment_db"
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 30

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

    ALLOWED_ORIGINS: List[str] = ["*"]

    class Config:
        env_file = ".env"
        case_sensitive = True
