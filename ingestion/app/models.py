from datetime import datetime

from pydantic import BaseModel, field_validator


class TelemetryRequest(BaseModel):
    value: float
    timestamp: datetime | None = None

    @classmethod
    @field_validator("timestamp", mode="before")
    def parse_timestamp(cls, v):
        if isinstance(v, str):
            return datetime.fromisoformat(v)
        return v
