from common.config import settings
from pipeline.flow import pipeline

pipeline.serve(
    name="pipeline",
    interval=settings.flow_interval,
    global_limit=1,
    pause_on_shutdown=False,
)
