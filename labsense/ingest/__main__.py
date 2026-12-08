import argparse
import asyncio

from prometheus_client import start_http_server

from labsense.ingest.load import load
from labsense.ingest.streams import setup
from labsense.ingest.validate import validate

METRICS_PORT = 9100

parser = argparse.ArgumentParser()
parser.add_argument("role", choices=["setup", "validate", "load"])
role = parser.parse_args().role
if role != "setup":
    start_http_server(METRICS_PORT)
asyncio.run({"setup": setup, "validate": validate, "load": load}[role]())
