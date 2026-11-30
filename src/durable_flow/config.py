from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DF_", env_file=".env", extra="ignore")

    database_url: str = "postgresql+psycopg://df:df@localhost:5432/durable_flow"
    lease_seconds: float = 30.0
    poll_interval_seconds: float = 0.5


@lru_cache
def get_settings() -> Settings:
    return Settings()
