from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    VERSION: str = "1.0.0"
    ENVIRONMENT: str = "development"
    PAYMENT_SERVICE_URL: str = "http://payment-service:8001"
    MERCHANT_SERVICE_URL: str = "http://merchant-service:8002"
    SETTLEMENT_SERVICE_URL: str = "http://settlement-service:8003"
    RECONCILIATION_SERVICE_URL: str = "http://reconciliation-service:8004"
    NOTIFICATION_SERVICE_URL: str = "http://notification-service:8005"
    AUDIT_SERVICE_URL: str = "http://audit-service:8006"
    AI_OPS_SERVICE_URL: str = "http://ai-ops-service:8007"
    REDIS_URL: str = "redis://redis:6379/0"
    JWT_SECRET_KEY: str = "dev-secret"

    class Config:
        env_file = ".env"
