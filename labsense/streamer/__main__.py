import argparse
import asyncio

from labsense.config import settings
from labsense.streamer.replay import run

parser = argparse.ArgumentParser()
parser.add_argument("--source", default="stream", help="data split to replay")
parser.add_argument("--seed", type=int)
parser.add_argument("--speedup", type=float, default=settings.speedup)
parser.add_argument(
    "--replay", help="session id to replay with the same seed and start point"
)
args = parser.parse_args()
asyncio.run(run(args.source, args.seed, args.speedup, args.replay))
