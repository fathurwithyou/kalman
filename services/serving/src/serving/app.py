import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated

import numpy as np
from fastapi import Depends, FastAPI, HTTPException
from prometheus_client import Gauge, Histogram, make_asgi_app
from pydantic import BaseModel

from common import features, registry, tables
from common.config import settings
from common.registry import ProductionModel
from common.tables import Table

LATENCY = Histogram(
    "labsense_predict_seconds", "Model inference latency per /predict request"
)
MODEL_VERSION = Gauge(
    "labsense_model_version", "Registry version of the production model in use"
)


class Window(BaseModel):
    moteid: int
    window_start: datetime
    values: dict[str, float | None]


class Prediction(BaseModel):
    moteid: int
    window_start: datetime
    fault_score: float
    is_fault: bool
    model_version: str


def track_production(app: FastAPI) -> None:
    while True:
        app.state.model = registry.follow_production(app.state.model)
        if app.state.model:
            MODEL_VERSION.set(int(app.state.model.version))
        time.sleep(settings.model_poll.total_seconds())


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.model = None
    threading.Thread(target=track_production, args=(app,), daemon=True).start()
    yield


app = FastAPI(title="LabSense prediction API", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


async def production_model() -> ProductionModel:
    if app.state.model is None:
        raise HTTPException(503, "no production model loaded yet")
    return app.state.model


Model = Annotated[ProductionModel, Depends(production_model)]


@app.get("/healthz")
async def healthz(model: Model) -> dict[str, str]:
    return {"model_version": model.version}


@app.post("/predict")
def predict(windows: list[Window], model: Model) -> list[Prediction]:
    table: Table = {
        "moteid": np.array([w.moteid for w in windows], dtype=np.int64),
        "window_start": np.array([w.window_start for w in windows], dtype=object),
    } | {
        name: np.array([w.values.get(name) for w in windows], dtype=np.float64)
        for name in features.MODEL_FEATURES[1:]
    }
    with LATENCY.time():
        scored = model.score(table)
    names = list(Prediction.model_fields)
    return [
        Prediction(**dict(zip(names, row, strict=True)))
        for row in tables.rows(scored, *names)
    ]
