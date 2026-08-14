from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+psycopg://ingestion:ingestion@localhost:5432/ingestion"
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = 5672
    rabbitmq_username: str = "guest"
    rabbitmq_password: str = "guest"
    rabbitmq_vhost: str = "/"
    ingestion_queue_name: str = "ingestion_events"
    dlq_queue_name: str = "dead_letter_events"
    producer_port: int = 8000
    consumer_port: int = 8001
    retry_count: int = 3
    retry_backoff_base_seconds: int = 1
    log_level: str = "INFO"
    consumer_auto_start: bool = True

    @property
    def rabbitmq_url(self) -> str:
        return (
            f"amqp://{self.rabbitmq_username}:{self.rabbitmq_password}"
            f"@{self.rabbitmq_host}:{self.rabbitmq_port}{self.rabbitmq_vhost}"
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
