from enum import StrEnum


class Role(StrEnum):
    ADMIN = "admin"
    OPERATOR = "operator"
    VIEWER = "viewer"


class Status(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Action(StrEnum):
    NEW_INPUT = "input.created"
    QUEUE = "run.queued"
    COMPLETE = "run.finished"


# Receipts promise a status and a reader must not observe anything older. Runs
# only move forward, so a small lattice expresses "no older than" as "at least
# this far along": a queued or running receipt never claims a terminal
# outcome, while a successful or failed receipt covers the finished stage.
STAGE = {
    Status.QUEUED: "queued",
    Status.RUNNING: "running",
    Status.SUCCEEDED: "finished",
    Status.FAILED: "finished",
}
STAGE_RANK = {"queued": 0, "running": 1, "finished": 2}


def stage_of(status: str) -> str:
    return STAGE[Status(status)]


def stage_rank(status: str) -> int:
    return STAGE_RANK[stage_of(status)]


def reached_at_least(current: str, promised: str) -> bool:
    """Whether ``current`` is no older than the ``promised`` status."""
    current, promised = Status(current), Status(promised)
    if stage_rank(current) < stage_rank(promised):
        return False
    # A terminal status is final for a run. A receipt that names one outcome
    # (succeeded or failed) cannot be backed by the other one.
    return stage_of(promised) != "finished" or current == promised


WRITERS = frozenset({Role.ADMIN, Role.OPERATOR})
LEASE_MS = 60_000
MAX_ATTEMPTS = 3
