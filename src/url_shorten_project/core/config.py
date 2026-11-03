from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):

    APP_NAME: str = "LinkPulse"

    APP_VERSION: str = "0.2.0"

    ENVIRONMENT: str = "development"

    DEBUG: bool = True

    API_V1_PREFIX: str = "/api/v1"
    
    DATABASE_URL: str

    REDIS_HOST: str = "localhost"

    REDIS_PORT: int = 6379

    REDIS_DB: int = 0

    REDIS_PASSWORD: str | None = None

    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"

    KAFKA_CLICK_TOPIC: str = "linkpulse.clicks"

    KAFKA_CLIENT_ID: str = "linkpulse-api"

    KAFKA_QUEUE_SIZE: int = 10000

    KAFKA_CONSUMER_GROUP: str = "linkpulse-analytics-group"

    KAFKA_DLQ_TOPIC: str = "linkpulse.clicks.dlq"

    KAFKA_CONSUMER_AUTO_OFFSET_RESET: str = "earliest"

    CLICKHOUSE_HOST: str = "localhost"

    CLICKHOUSE_PORT: int = 8123

    CLICKHOUSE_DATABASE: str = "linkpulse_analytics"

    CLICKHOUSE_USERNAME: str = "linkpulse_user"
    
    CLICKHOUSE_PASSWORD: str = "linkpulse_clickhouse_password"

    RATE_LIMIT_REQUESTS: int = 10
    
    RATE_LIMIT_WINDOW_SECONDS: int = 60

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()