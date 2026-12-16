import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime

import pyarrow as pa
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import Gauge, Histogram, make_asgi_app
from pydantic import BaseModel

from common import features
from common.config import settings
from common.registry import ProductionModel, follow_production

LATENCY = Histogram(
    "labsense_predict_seconds", "Model inference latency per /predict request"
)
MODEL_VERSION = Gauge(
    "labsense_model_version", "Registry version of the production model in use"
)

model: ProductionModel | None = None


def track_production() -> None:
    global model
    while True:
        model = follow_production(model)
        if model:
            MODEL_VERSION.set(int(model.version))
        time.sleep(settings.model_poll.total_seconds())


class Window(BaseModel):
    moteid: int
    window_start: datetime
    values: dict[str, float | None]


@asynccontextmanager
async def lifespan(_: FastAPI):
    threading.Thread(target=track_production, daemon=True).start()
    yield


app = FastAPI(title="LabSense prediction API", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


@app.get("/healthz")
def healthz(response: Response) -> dict:
    response.status_code = 200 if model else 503
    return {"model_version": model and model.version}


@app.post("/predict")
def predict(windows: list[Window]) -> list[dict]:
    m = model
    if m is None:
        raise HTTPException(503, "no production model loaded yet")
    cols: dict[str, pa.Array] = {
        "moteid": pa.array([w.moteid for w in windows], type=pa.int64()),
        "window_start": pa.array(
            [w.window_start for w in windows], type=pa.timestamp("us")
        ),
    }
    for name in features.MODEL_FEATURES[1:]:
        cols[name] = pa.array([w.values.get(name) for w in windows], type=pa.float64())
    f = pa.table(cols)
    with LATENCY.time():
        scored = m.score(f)
    columns = ["moteid", "window_start", "fault_score", "is_fault", "model_version"]
    return scored.select(columns).to_pylist()
