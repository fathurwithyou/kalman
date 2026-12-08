from labsense.config import settings
from labsense.pipeline.flow import pipeline

pipeline.serve(
    name="pipeline",
    interval=settings.flow_interval,
    global_limit=1,
    pause_on_shutdown=False,
)
