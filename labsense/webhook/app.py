import json
from typing import Literal

import psycopg
from fastapi import FastAPI
from psycopg.types.json import Jsonb

app = FastAPI(title="LabSense alert receiver")


# Stored in Postgres, so every replica answers with the same list.
@app.post("/{kind}")
def receive(kind: Literal["alert", "notify"], payload: dict) -> dict:
    """/alert takes the scorer's fault alerts, /notify the pipeline's failures."""
    with psycopg.connect() as conn:
        conn.execute(
            "INSERT INTO received (kind, payload) VALUES (%s, %s)",
            (kind, Jsonb(payload)),
        )
    print(json.dumps({"kind": kind, "payload": payload}), flush=True)
    return {"ok": True}


@app.get("/received")
def list_received(kind: Literal["alert", "notify"] | None = None) -> list[dict]:
    """The latest 10 000 entries, oldest first."""
    with psycopg.connect() as conn:
        rows = conn.execute(
            """SELECT kind, received_at, payload FROM received
               WHERE %(kind)s::text IS NULL OR kind = %(kind)s
               ORDER BY id DESC LIMIT 10000""",
            {"kind": kind},
        ).fetchall()
    return [
        {"kind": k, "received_at": at.isoformat(), "payload": body}
        for k, at, body in reversed(rows)
    ]
