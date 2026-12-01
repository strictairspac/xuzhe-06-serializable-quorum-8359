"""Receipt-consistent run lookups.

Every accepted or finished run is handed out together with a receipt naming
the run and the status the writer had just committed. A reader replays that
receipt, possibly from another terminal and through a read-only standby, and
must never observe a status older than the receipt.

A lookup without a receipt is best-effort and reads the standby only. A lookup
with a receipt polls the standby for at most ``REPLICA_WAIT_MS``; if the
standby still does not show a snapshot that honours the receipt, the
authoritative primary answers. If the primary is unreachable too, the lookup
is reported as temporarily unavailable rather than guessed.
"""

import logging
import time
from dataclasses import dataclass

from sqlalchemy.exc import SQLAlchemyError

from src.config import REPLICA_POLL_MS, REPLICA_WAIT_MS
from src.constants import reached_at_least, stage_of
from src.database import engine, replica_engine
from src.repositories.runs import consistent, read_snapshot
from src.security.receipts import Receipt

logger = logging.getLogger(__name__)


class RunNotFound(Exception):
    """Neither source knows this run."""


class Conflict(Exception):
    """The stored run cannot back the promise carried by the receipt."""


class Unavailable(Exception):
    """Neither the standby nor the primary could answer the lookup."""


@dataclass(frozen=True)
class Answer:
    row: dict
    source: str


def _satisfied(row: dict, receipt: Receipt | None) -> bool:
    # Status and evidence come from one MVCC snapshot, so a success seen here
    # always carries both evidence tiers from that same commit. With a
    # receipt, the status must additionally be no older than the promise.
    return consistent(row) and (receipt is None or reached_at_least(row["status"], receipt.status))


def _read(source, run_id: str):
    with source.connect() as connection:
        return read_snapshot(connection, run_id)


def _may_still_arrive(row: dict | None) -> bool:
    """Whether replaying more WAL could turn this snapshot into a valid answer."""
    if row is None:
        # The run itself may still be in WAL that has not been replayed.
        return True
    if stage_of(row["status"]) == "finished":
        # Terminal outcomes are final for a run, so replay cannot rewrite one
        # into a different outcome. An older receipt will never be honoured.
        return False
    # Queued or running can still advance to the promised status; a success
    # whose evidence record has not replayed yet can still become consistent.
    return True


def _await_replica(run_id: str, receipt: Receipt):
    """Poll the standby for up to ``REPLICA_WAIT_MS`` for a snapshot honouring
    the receipt.

    An unreachable standby falls through immediately: polling it again cannot
    make it answer, and its connect timeout must not stretch the budget. A
    snapshot that replay can no longer change likewise ends the wait early.
    """
    deadline = time.monotonic() + REPLICA_WAIT_MS / 1000
    while True:
        try:
            row = _read(replica_engine, run_id)
        except SQLAlchemyError:
            logger.warning("Replica unavailable for run %s", run_id, exc_info=True)
            return None
        if row is not None and _satisfied(row, receipt):
            return row
        if not _may_still_arrive(row):
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(REPLICA_POLL_MS / 1000, remaining))


def _replica_snapshot(run_id: str):
    try:
        return _read(replica_engine, run_id)
    except SQLAlchemyError as error:
        raise Unavailable("Replica lookup failed") from error


def lookup(run_id: str, receipt: Receipt | None) -> Answer:
    if receipt is None:
        # No receipt means no freshness promise, so serve what the standby
        # currently has. An unreachable standby is still an unavailable read.
        row = _replica_snapshot(run_id)
        if row is None or not _satisfied(row, None):
            raise RunNotFound("Run not found")
        return Answer(row, "replica")

    row = _await_replica(run_id, receipt)
    if row is not None:
        return Answer(row, "replica")

    try:
        with engine.connect() as connection:
            primary_row = read_snapshot(connection, run_id)
    except SQLAlchemyError as error:
        raise Unavailable("Primary lookup failed") from error

    if primary_row is None:
        raise RunNotFound("Run not found")
    if not _satisfied(primary_row, receipt):
        # The primary itself cannot back the receipt (for instance an old
        # receipt replayed against a newer incarnation with the same id).
        # Serving it would answer with a stale status, so refuse instead.
        raise Conflict("Stored run is older than the receipt")
    return Answer(primary_row, "primary")
