from sqlalchemy.ext.asyncio import AsyncSession

from ingestion.db.database import AsyncSessionLocal
from ingestion.db.repositories import TelemetryRepository


class UnitOfWork:
    def __init__(self):
        self.session: AsyncSession | None = None
        self.telemetry: TelemetryRepository | None = None

    async def __aenter__(self):
        self.session = AsyncSessionLocal()
        self.telemetry = TelemetryRepository(self.session)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        try:
            if exc_type is None:
                await self.session.commit()
            else:
                await self.session.rollback()
        except Exception as e:
            raise e
        finally:
            await self.session.close()
