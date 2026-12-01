import os

from sqlalchemy import URL

# Credentials and secrets have no defaults; every other setting falls back to
# the single-host demo topology documented in .env.example.
PROJECT = os.environ["COMPOSE_PROJECT_NAME"]
JWT_SECRET = os.environ["JWT_SECRET"]
REDIS_URL = os.environ["REDIS_URL"]
DEMO_PASSWORD = os.environ["DEMO_PASSWORD"]
if len(JWT_SECRET) < 32:
    raise RuntimeError("JWT_SECRET must contain at least 32 characters")

SEED_DEMO = os.getenv("SEED_DEMO", "true").lower() == "true"
DB_DRIVER = os.environ["DB_DRIVER"]
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_NAME = os.environ["DB_NAME"]


def _port(name: str) -> int | None:
    raw = os.environ.get(name)
    return int(raw) if raw else None


# DB_HOST/DB_CONNECT_PORT address the authoritative primary from inside the
# container network; DB_PORT only publishes the host port.
DATABASE = URL.create(
    DB_DRIVER,
    username=DB_USER,
    password=DB_PASSWORD,
    host=os.environ.get("DB_HOST", "db"),
    port=_port("DB_CONNECT_PORT"),
    database=DB_NAME,
)

# The query path prefers this streaming standby. It may briefly lack the newest
# commit, so lookups carry a receipt watermark and fall back to the primary
# whenever the standby cannot prove it has replayed that far.
REPLICA_DATABASE = URL.create(
    os.environ.get("DB_REPLICA_DRIVER", DB_DRIVER),
    username=os.environ.get("DB_REPLICA_USER", DB_USER),
    password=os.environ.get("DB_REPLICA_PASSWORD", DB_PASSWORD),
    host=os.environ.get("DB_REPLICA_HOST", "replica"),
    port=_port("DB_REPLICA_PORT"),
    database=os.environ.get("DB_REPLICA_NAME", DB_NAME),
)

# Longest the standby may be polled for the receipt watermark before the
# authoritative primary answers instead.
REPLICA_WAIT_MS = int(os.environ.get("REPLICA_WAIT_MS", "2000"))
if not 0 <= REPLICA_WAIT_MS <= 10_000:
    raise RuntimeError("REPLICA_WAIT_MS must be between 0 and 10000")
REPLICA_POLL_MS = int(os.environ.get("REPLICA_POLL_MS", "50"))
if not 10 <= REPLICA_POLL_MS <= 1_000:
    raise RuntimeError("REPLICA_POLL_MS must be between 10 and 1000")
