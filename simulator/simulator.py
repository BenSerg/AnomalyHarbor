import logging
import time
from datetime import UTC, datetime

import numpy as np
import requests
from pydantic import BaseModel

from ingestion.common.config import config

logger = logging.getLogger(__name__)


class Signal(BaseModel):
    base: float
    amplitude: float
    frequency: float
    noise: float

    def calculate(self, t):
        return (
            self.base
            + self.amplitude * np.sin(self.frequency * t)
            + np.random.normal(0, self.noise)
        )


def create_anomaly(x):
    x *= np.random.uniform(2, 3)
    return x


def main():
    sig = Signal(base=50, amplitude=10, frequency=0.5, noise=2)
    start = datetime.now(tz=UTC)
    try:
        while True:
            now = datetime.now(tz=UTC)
            t = (now - start).total_seconds()

            tick_start = time.monotonic()
            for sensor in config.SENSORS_IDS:
                value = sig.calculate(t)
                if np.random.randint(1, 200) == 1:
                    value = create_anomaly(value)
                payload = {"value": value, "timestamp": now.isoformat()}
                try:
                    response = requests.post(
                        f"{config.BASE_URL}/sensor/{sensor}/data",
                        json=payload,
                        timeout=5,
                    )
                    if response.status_code == 202:
                        logger.info(f"Отправлено: {payload}")
                    else:
                        logger.error(f"Ошибка {response.status_code}: {response.text}")
                except requests.exceptions.ConnectionError:
                    logger.error(
                        "Не удалось подключиться к серверу для сенсора %s", sensor
                    )
            elapsed = time.monotonic() - tick_start
            time.sleep(max(0, config.SIMULATOR_INTERVAL_SECONDS - elapsed))

    except KeyboardInterrupt:
        logger.info("Симулятор остановлен вручную")


if __name__ == "__main__":
    main()
