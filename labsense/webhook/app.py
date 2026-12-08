import json
from collections import deque
from datetime import UTC, datetime
from typing import Literal

from fastapi import FastAPI

app = FastAPI(title="LabSense alert receiver")
received: deque[dict] = deque(maxlen=10_000)


@app.post("/{kind}")
def receive(kind: Literal["alert", "notify"], payload: dict) -> dict:
    """/alert takes the scorer's fault alerts, /notify the pipeline's failures."""
    entry = {
        "kind": kind,
        "received_at": datetime.now(UTC).isoformat(),
        "payload": payload,
    }
    received.append(entry)
    print(json.dumps(entry), flush=True)
    return {"ok": True}


@app.get("/received")
def list_received(kind: Literal["alert", "notify"] | None = None) -> list[dict]:
    return [entry for entry in received if kind in (None, entry["kind"])]
