from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    VERSION: str = "1.0.0"
    ENVIRONMENT: str = "development"
    DATABASE_URL: str = (
        "postgresql+asyncpg://merchant_user:password@localhost:5432/merchant_db"
    )
    REDIS_URL: str = "redis://localhost:6379/1"

    class Config:
        env_file = ".env"
