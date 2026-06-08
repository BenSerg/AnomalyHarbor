from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from ingestion.common.config import config

engine = create_async_engine(config.POSTGRES_DSN)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
