import httpx
import psycopg
from prometheus_client import start_http_server

from common import features, sharding
from common.config import settings
from scorer.scoring import Scorer

start_http_server(settings.metrics_port)
partitions = sharding.owned()
with (
    psycopg.connect(autocommit=True) as db,
    httpx.Client(base_url=settings.webhook_url, timeout=5) as webhook,
):
    db.execute(sharding.lock_query("scorer", partitions))
    Scorer(db, webhook, partitions, features.load_mote_locs()).run()
