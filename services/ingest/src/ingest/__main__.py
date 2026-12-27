import argparse
import asyncio

from prometheus_client import start_http_server

from common.config import settings
from ingest import load, streams, validate

parser = argparse.ArgumentParser()
parser.add_argument("role", choices=["setup", "validate", "load"])
role = parser.parse_args().role
if role != "setup":
    start_http_server(settings.metrics_port)
asyncio.run(
    {"setup": streams.setup, "validate": validate.run, "load": load.run}[role]()
)
