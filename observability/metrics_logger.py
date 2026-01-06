import json
import time
from typing import Optional , Dict , Union

from logs.logger_config import setup_logger

logger = setup_logger("metrics", __file__)


def log_metric(
    metric: str,
    value: Union[int, float],
    layer: str,
    batch_id: Optional[int] = None,
    extra: Optional[Dict] = None
):
    payload = {
        "metric": metric,
        "value": value,
        "layer": layer,
        "timestamp": int(time.time())
    }

    if batch_id is not None:
        payload["batch_id"] = batch_id

    if extra:
        payload.update(extra)

    logger.info(json.dumps(payload))
