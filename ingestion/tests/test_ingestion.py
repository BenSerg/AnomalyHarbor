import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from ingestion.common.config import config

engine = create_async_engine(config.POSTGRES_DSN, echo=False)


async def main():
    async with engine.connect() as conn:
        res = await conn.execute(
            text(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public'"
            )
        )
        tables = [row[0] for row in res]
        print("Tables:", tables)
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
