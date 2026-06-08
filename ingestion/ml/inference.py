import asyncio
import logging
import os
import pickle
import time
from collections import deque

import numpy as np
import pandas as pd
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ingestion.common.config import config
from ingestion.db.models import Anomalies, Predictions

logger = logging.getLogger(__name__)

# --- Prometheus метрики ---
INFERENCE_CYCLES_TOTAL = Counter(
    "inference_cycles_total", "Total number of inference cycles"
)
INFERENCE_ERRORS_TOTAL = Counter(
    "inference_errors_total", "Total number of inference errors"
)
ANOMALIES_DETECTED_TOTAL = Counter(
    "anomalies_detected_total", "Total number of detected anomalies"
)
PREDICTIONS_TOTAL = Counter(
    "predictions_total", "Total number of generated predictions"
)
INFERENCE_DURATION_SECONDS = Histogram(
    "inference_duration_seconds",
    "Duration of one inference cycle",
    buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0],
)
MODEL_LOADED = Gauge("model_loaded", "Whether a model is currently loaded", ["version"])

# --- Асинхронный движок для инференса ---
engine = create_async_engine(config.POSTGRES_DSN, echo=False)
AsyncSessionLocal = async_sessionmaker(
    engine, class_=AsyncSession, expire_on_commit=False
)

# --- Конфигурация (повышенная чувствительность) ---
MODEL_DIR = "models"
INFERENCE_INTERVAL = 10
ANOMALY_STD_MULTIPLIER = 2.0  # ниже порог → больше аномалий
BUFFER_SIZE = 20  # быстрее набирается статистика


def load_model(model_dir):
    """Загружает последнюю модель."""
    model_files = [f for f in os.listdir(model_dir) if f.endswith(".pkl")]
    if not model_files:
        raise ValueError(f"Не найдено .pkl файлов в директории {model_dir}")

    latest_file = os.path.join(
        model_dir,
        max(model_files, key=lambda f: os.path.getmtime(os.path.join(model_dir, f))),
    )

    with open(latest_file, "rb") as f:
        try:
            model = pickle.load(f)
            logger.info(f"Загружена модель из файла: {latest_file}")
            MODEL_LOADED.labels(version=os.path.basename(latest_file)).set(1)
            return model
        except Exception as e:
            MODEL_LOADED.labels(version="none").set(0)
            logger.error(f"Ошибка в ходе чтения файла {latest_file}: {e!s}")
            raise


async def load_data(input_size: int) -> pd.DataFrame:
    """Загружает последние `input_size` точек для каждого датчика."""
    logger.info("Загрузка последних данных для инференса...")
    query = text(
        """
        SELECT sensor_id, value, timestamp
        FROM (
            SELECT sensor_id, value, timestamp,
                   ROW_NUMBER() OVER (PARTITION BY sensor_id ORDER BY timestamp DESC) AS rn
            FROM telemetry
        ) sub
        WHERE sub.rn <= :input_size
        """
    )
    async with AsyncSessionLocal() as session:
        result = await session.execute(query, params={"input_size": input_size})
        rows = result.all()

    if not rows:
        logger.warning("В БД нет данных для инференса.")
        return pd.DataFrame(columns=["unique_id", "ds", "y"])

    return await asyncio.to_thread(
        lambda: (
            pd.DataFrame(rows, columns=["sensor_id", "value", "timestamp"])
            .rename(columns={"sensor_id": "unique_id", "value": "y", "timestamp": "ds"})
            .sort_values(by=["unique_id", "ds"])
        )
    )


async def predict(model, df):
    """Делает предсказание на основе модели и данных."""
    if df.empty:
        logger.warning("Датафрейм пуст, предсказание невозможно.")
        return df

    logger.info("Выполнение предсказания...")
    try:
        forecast_df = await asyncio.to_thread(model.predict, df)
        logger.info("Предсказание успешно выполнено.")
        return forecast_df
    except Exception as e:
        logger.error(f"Ошибка во время предсказания: {e!s}")
        raise


def compute_residuals(df, forecast_df):
    """Вычисляет остатки между фактическими значениями и прогнозом."""
    last_actuals = df.groupby("unique_id").tail(1)[["unique_id", "y"]].copy()

    prediction_col = [
        col for col in forecast_df.columns if col not in ["ds", "unique_id"]
    ][0]
    next_step_forecast = (
        forecast_df.groupby("unique_id")
        .first()
        .reset_index()[["unique_id", prediction_col]]
    )

    residuals = pd.merge(last_actuals, next_step_forecast, on="unique_id")
    residuals["residual"] = residuals["y"] - residuals[prediction_col]
    residuals["ds"] = df.groupby("unique_id").tail(1)["ds"].values
    residuals["anomaly_score"] = 0.0
    residuals["is_anomaly"] = False

    return residuals, prediction_col


def update_anomaly_detection(residuals, residual_buffer):
    """Адаптивный Z‑score по буферу остатков."""
    if len(residual_buffer) < 3:  # достаточно 3 точек для начала
        return residuals

    buffer_array = np.array(residual_buffer)
    mean = buffer_array.mean()
    std = buffer_array.std()
    if std == 0:
        std = 1e-6

    for i in range(len(residuals)):
        res = residuals.iloc[i]["residual"]
        z_score = abs(res - mean) / std
        residuals.at[residuals.index[i], "anomaly_score"] = z_score
        if z_score > ANOMALY_STD_MULTIPLIER:
            residuals.at[residuals.index[i], "is_anomaly"] = True

    return residuals


async def save_predictions(session, residuals, prediction_col, model_version="v0.1"):
    """Сохраняет прогнозы и аномалии в базу данных."""
    predictions_count = 0
    anomalies_count = 0

    for _, row in residuals.iterrows():
        pred = Predictions(
            sensor_id=row["unique_id"],
            timestamp=pd.Timestamp(row["ds"]).to_pydatetime(),
            predicted_value=float(row[prediction_col]),
            value=float(row["y"]),
            model_version=model_version,
        )
        session.add(pred)
        predictions_count += 1

        if row["is_anomaly"]:
            anomaly = Anomalies(
                sensor_id=row["unique_id"],
                timestamp=pd.Timestamp(row["ds"]).to_pydatetime(),
                value=float(row["y"]),
                predicted_value=float(row[prediction_col]),
                anomaly_score=float(row["anomaly_score"]),
                model_version=model_version,
            )
            session.add(anomaly)
            anomalies_count += 1

    await session.commit()

    PREDICTIONS_TOTAL.inc(predictions_count)
    ANOMALIES_DETECTED_TOTAL.inc(anomalies_count)

    logger.info(
        f"Сохранены результаты для {predictions_count} датчиков. "
        f"Обнаружено {anomalies_count} аномалий."
    )


async def main():
    """Главный асинхронный цикл инференс-сервиса."""
    logging.basicConfig(level=logging.INFO)
    logger.info("Запуск инференс-сервиса...")

    start_http_server(8002)
    logger.info("Метрики Prometheus доступны на порту 8002")

    try:
        model = load_model(MODEL_DIR)
    except ValueError:
        logger.error("Нет доступных моделей. Сервис остановлен.")
        return

    input_size = model.models[0].input_size
    horizon = model.models[0].h
    logger.info(f"Модель загружена. input_size={input_size}, horizon={horizon}")

    residual_buffer = deque(maxlen=BUFFER_SIZE)

    while True:
        logger.info("--- Новый цикл инференса ---")
        start_time = time.monotonic()
        try:
            df = await load_data(input_size)
            if df.empty:
                await asyncio.sleep(INFERENCE_INTERVAL)
                continue

            forecast_df = await predict(model, df)

            residuals, prediction_col = compute_residuals(df, forecast_df)

            for _, row in residuals.iterrows():
                residual_buffer.append(row["residual"])
            residuals = update_anomaly_detection(residuals, residual_buffer)

            async with AsyncSessionLocal() as session:
                await save_predictions(session, residuals, prediction_col)

            INFERENCE_CYCLES_TOTAL.inc()

        except Exception:
            logger.exception(
                "Критическая ошибка в цикле инференса. Продолжаем через 10 секунд..."
            )
            INFERENCE_ERRORS_TOTAL.inc()

        finally:
            duration = time.monotonic() - start_time
            INFERENCE_DURATION_SECONDS.observe(duration)

        await asyncio.sleep(INFERENCE_INTERVAL)


if __name__ == "__main__":
    asyncio.run(main())
