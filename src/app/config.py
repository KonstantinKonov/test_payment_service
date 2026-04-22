from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    api_key: str = Field(default="supersecretkey")
    api_host: str = Field(default="0.0.0.0")
    api_port: int = Field(default=8000)

    postgres_host: str = Field(default="postgres")
    postgres_port: int = Field(default=5432)
    postgres_user: str = Field(default="payments")
    postgres_password: str = Field(default="payments")
    postgres_db: str = Field(default="payments")

    rabbitmq_host: str = Field(default="rabbitmq")
    rabbitmq_port: int = Field(default=5672)
    rabbitmq_user: str = Field(default="guest")
    rabbitmq_password: str = Field(default="guest")

    outbox_poll_interval_seconds: float = Field(default=1.0)
    outbox_batch_size: int = Field(default=100)

    processing_min_seconds: float = Field(default=2.0)
    processing_max_seconds: float = Field(default=5.0)
    processing_success_rate: float = Field(default=0.9)

    webhook_max_attempts: int = Field(default=3)
    webhook_initial_backoff_seconds: float = Field(default=2.0)
    webhook_timeout_seconds: float = Field(default=10.0)

    log_level: str = Field(default="INFO")

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def database_url_sync(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def rabbitmq_url(self) -> str:
        return (
            f"amqp://{self.rabbitmq_user}:{self.rabbitmq_password}"
            f"@{self.rabbitmq_host}:{self.rabbitmq_port}/"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
