import pathlib

from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = pathlib.Path(__file__).resolve().parent.parent.parent


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=f"{BASE_DIR}/config/.env", env_file_encoding="utf-8", extra="ignore"
    )

    BASE_URL: str
    RABBITMQ_URL: str
    EXCHANGE_NAME: str
    SENSORS_IDS: list[str]
    POSTGRES_DSN: str
    QUEUE_NAME: str
    METRICS_PORT: int
    SIMULATOR_INTERVAL_SECONDS: int

    def build_routing_key(self, sensor_id: str) -> str:
        return f"sensor.{sensor_id}"


config = Config()
