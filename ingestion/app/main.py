import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from fastapi import FastAPI, HTTPException, status
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from ingestion.app.models import TelemetryRequest
from ingestion.app.publisher import RabbitMQPublisher
from ingestion.common.config import config

instrumentator = Instrumentator(excluded_handlers=["/health/live", "/health/ready"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    # startup
    app.state.publisher = RabbitMQPublisher()
    await app.state.publisher.connect()
    yield

    # shutdown
    await app.state.publisher.close()


app = FastAPI(lifespan=lifespan)
instrumentator.instrument(app=app)
instrumentator.expose(app=app)


@app.get("/health/live")
async def liveness():
    return {"status": "alive"}


@app.get("/health/ready")
async def readiness():
    publisher = getattr(app.state, "publisher", None)
    if (
        publisher is None
        or publisher.connection is None
        or publisher.connection.is_closed
    ):
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"status": "not ready"},
        )
    return {"status": "ready"}


@app.post("/sensor/{sensor_id}/data")
async def ingest_data(sensor_id: str, data: TelemetryRequest):
    if sensor_id not in config.SENSORS_IDS:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="Указан неверный sensor_id"
        )

    data.timestamp = data.timestamp or datetime.now(tz=UTC)
    payload = {
        "sensor_id": sensor_id,
        "value": data.value,
        "timestamp": data.timestamp.isoformat(),
    }
    try:
        await app.state.publisher.publish(sensor_id=sensor_id, message=payload)
    except Exception as e:
        logging.error(msg=f"Ошибка публикации в очередь: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Ошибка публикации в очередь",
        ) from e
    return JSONResponse(
        content={"status": "SUCCESS"}, status_code=status.HTTP_202_ACCEPTED
    )
