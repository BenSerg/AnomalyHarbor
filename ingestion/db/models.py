from datetime import UTC, datetime

from sqlalchemy import Column, DateTime, Float, Index, Integer, String
from sqlalchemy.ext.declarative import declarative_base

Base = declarative_base()


class Telemetry(Base):
    __tablename__ = "telemetry"
    id = Column(Integer, primary_key=True, autoincrement=True)
    sensor_id = Column(String, nullable=False)
    value = Column(Float, nullable=False)
    timestamp = Column(DateTime(timezone=True), nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(tz=UTC))


class Predictions(Base):
    __tablename__ = "predictions"
    id = Column(Integer, primary_key=True, autoincrement=True)
    sensor_id = Column(String, nullable=False)
    predicted_value = Column(Float, nullable=False)
    value = Column(Float, nullable=False)
    model_version = Column(String, nullable=False)
    timestamp = Column(DateTime(timezone=True), nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(tz=UTC))

    __table_args__ = (
        Index("idx_predictions_sensor_timestamp", "sensor_id", "timestamp"),
    )


class Anomalies(Base):
    __tablename__ = "anomalies"
    id = Column(Integer, primary_key=True, autoincrement=True)
    sensor_id = Column(String, nullable=False)
    value = Column(Float, nullable=False)
    predicted_value = Column(Float, nullable=False)
    anomaly_score = Column(Float, nullable=False)
    model_version = Column(String, nullable=False)
    timestamp = Column(DateTime(timezone=True), nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(tz=UTC))

    __table_args__ = (
        Index("idx_anomalies_sensor_timestamp", "sensor_id", "timestamp"),
    )
