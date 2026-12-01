from redis import Redis
from sqlalchemy import create_engine, text

from src.config import DATABASE, PROJECT, REDIS_URL, REPLICA_DATABASE

engine = create_engine(DATABASE, pool_pre_ping=True, pool_size=6, max_overflow=4)
# The standby is read-only and every statement against it is short, so a small
# pool is enough. A short connect timeout keeps a sleeping standby from eating
# the receipt lookup budget.
replica_engine = create_engine(
    REPLICA_DATABASE,
    pool_pre_ping=True,
    pool_size=4,
    max_overflow=2,
    connect_args={"connect_timeout": 2},
)
cache = Redis.from_url(REDIS_URL, socket_timeout=2, socket_connect_timeout=2)
worker_key = f"{PROJECT}:worker"


def dependencies_ready() -> None:
    # The primary must always be writable for the service to be ready. The
    # standby is optional: the query path overflows to the primary when it is
    # down, so a replica-less deployment stays healthy.
    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))
    cache.ping()
