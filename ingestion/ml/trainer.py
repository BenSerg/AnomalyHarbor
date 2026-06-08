import json
import logging
import os
import pickle
import random
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from neuralforecast import NeuralForecast
from neuralforecast.models import NHITS
from sqlalchemy import create_engine, text

from ingestion.common.config import config

engine = create_engine(config.POSTGRES_DSN.replace("+asyncpg", ""))

logger = logging.getLogger(__name__)


def load_data(hours: int = 4) -> pd.DataFrame:
    logger.info("Загрузка данных за %d часов от последней доступной метки", hours)

    max_ts_query = text("SELECT MAX(timestamp) FROM telemetry")
    try:
        max_ts_df = pd.read_sql_query(sql=max_ts_query, con=engine)
        max_ts = max_ts_df.iloc[0, 0]
    except Exception:
        logger.exception("Не удалось получить максимальный timestamp")
        return pd.DataFrame()

    if pd.isna(max_ts):
        logger.warning("Таблица telemetry пуста, загрузка данных невозможна")
        return pd.DataFrame()

    logger.info("Максимальный timestamp в БД: %s", max_ts)

    since = max_ts - timedelta(hours=hours)

    query = text(
        """
        SELECT sensor_id, value, timestamp
        FROM telemetry
        WHERE timestamp >= :since
        ORDER BY sensor_id, timestamp
    """
    )
    try:
        df = pd.read_sql_query(sql=query, con=engine, params={"since": since})
    except Exception:
        logger.exception("Ошибка при загрузке данных")
        return pd.DataFrame()

    logger.info("Загружено %d строк (c %s по %s)", len(df), since, max_ts)
    return df


def preprocess_data(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Предобработка: %d строк", len(df))

    new_df = df.rename(
        columns={"sensor_id": "unique_id", "timestamp": "ds", "value": "y"}
    ).sort_values(by=["unique_id", "ds"])
    logger.info("Предобработка %d строк завершена", len(new_df))
    return new_df


def train(
    df: pd.DataFrame,
    input_size=720,
    horizon=30,
    batch_size=64,
    max_steps=100,
):
    min_points = input_size + horizon

    point_counts = df.groupby("unique_id").size()
    valid_sensors = point_counts[point_counts >= min_points].index.tolist()
    excluded_ids = point_counts[point_counts < min_points].index.tolist()
    df = df[df["unique_id"].isin(valid_sensors)]
    if excluded_ids:
        logger.warning(
            "Недостаточное количество данных для %s. Датчики исключены из процесса обучения",
            excluded_ids,
        )
    if not valid_sensors:
        raise ValueError(
            "Отсутствуют датчики с корректным количеством данных. Остановка обучения..."
        )

    random.seed(42)
    np.random.seed(42)
    train_info = {
        "model_type": "NHITS",
        "sensor_count": len(valid_sensors),
        "excluded_sensors": excluded_ids,
        "date_start": df["ds"].min().isoformat(),
        "date_end": df["ds"].max().isoformat(),
        "total_rows": len(df),
        "freq": "5s",
    }
    model = NeuralForecast(
        models=[
            NHITS(
                input_size=input_size,
                h=horizon,
                batch_size=batch_size,
                max_steps=max_steps,
            )
        ],
        freq="5s",
    )
    try:
        logger.info(
            "Начато обучение модели с гиперпараметрами: "
            "input_size = %d, h = %d, batch_size = %d, max_steps = %d",
            input_size,
            horizon,
            batch_size,
            max_steps,
        )
        model.fit(df)
        logger.info("Обучение модели NHITS успешно завершено")

        return model, train_info

    except Exception:
        logger.exception("Ошибка в ходе обучения модели")
        raise


def save_model(model, train_info, model_dir):
    created_at = datetime.now()
    filename = f"nhits_{created_at.strftime('%Y%m%d_%H%M%S')}"
    os.makedirs(model_dir, exist_ok=True)
    model_path = os.path.join(model_dir, f"{filename}.pkl")
    meta_path = os.path.join(model_dir, f"{filename}.json")

    with open(model_path, "wb") as f:
        pickle.dump(model, f)
    logger.info("Модель сохранена: %s", model_path)

    metadata = {
        **train_info,
        "input_size": model.models[0].input_size,
        "h": model.models[0].h,
        "batch_size": model.models[0].batch_size,
        "max_steps": model.models[0].max_steps,
        "detector": "AdaptiveZScore",
        "zscore_buffer_size": 20,
        "zscore_threshold": 2.0,
        "created_at": created_at.isoformat(),
    }

    with open(meta_path, "w") as f:
        json.dump(metadata, f, indent=2, default=str)
    logger.info("Метаданные сохранены: %s", meta_path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    df = load_data()
    df = preprocess_data(df)
    model, train_info = train(df)
    save_model(model, train_info, "models")
