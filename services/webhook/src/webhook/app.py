import json
from datetime import datetime
from typing import Annotated, Literal

import psycopg
from fastapi import FastAPI, Query
from psycopg.rows import class_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel

Kind = Literal["alert", "notify"]


class Received(BaseModel):
    kind: Kind
    received_at: datetime
    payload: dict


app = FastAPI(title="LabSense alert receiver")


@app.post("/{kind}")
def receive(kind: Kind, payload: dict) -> dict:
    with psycopg.connect() as conn:
        conn.execute(
            t"INSERT INTO received (kind, payload) VALUES ({kind}, {Jsonb(payload)})"
        )
    print(json.dumps({"kind": kind, "payload": payload}), flush=True)
    return {"ok": True}


@app.get("/received")
def list_received(
    kind: Kind | None = None,
    limit: Annotated[int, Query(ge=1, le=10_000)] = 10_000,
) -> list[Received]:
    with psycopg.connect() as conn, conn.cursor(row_factory=class_row(Received)) as cur:
        return cur.execute(
            t"""SELECT kind, received_at, payload FROM (
                   SELECT * FROM received
                   WHERE {kind}::text IS NULL OR kind = {kind}
                   ORDER BY id DESC LIMIT {limit}
               ) AS latest
               ORDER BY id"""
        ).fetchall()
