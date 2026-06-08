from datetime import datetime

from ingestion.db.models import Telemetry


class TelemetryRepository:
    def __init__(self, session):
        self.session = session

    async def add(self, data: dict):
        note = Telemetry(
            sensor_id=data["sensor_id"],
            value=data["value"],
            timestamp=datetime.fromisoformat(data["timestamp"]),
        )

        self.session.add(note)
