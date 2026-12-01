from sqlalchemy import and_, or_, select
from sqlalchemy.exc import SQLAlchemyError

from src.constants import Action, LEASE_MS, MAX_ATTEMPTS, Status
from src.database import engine, replica_engine
from src.encoding import checksum, new_id, now_ms
from src.models import inputs, results, runs
from src.repositories.audit import record


# ``claim`` and ``lease_at_ms`` are execution bookkeeping; neither belongs in
# API payloads.
public = [column for column in runs.c if column.name not in {"claim", "lease_at_ms"}]
# Successful evidence always carries both isolation tiers side by side.
EVIDENCE_TIERS = ("repeatable_read", "serializable")


def enqueue(batch_id: str, actor: str):
    row = {
        "id": new_id(), "input_id": batch_id, "actor": actor,
        "status": Status.QUEUED, "attempts": 0, "created_at_ms": now_ms(),
    }
    with engine.begin() as connection:
        connection.execute(runs.insert().values(**row))
        record(connection, actor, Action.QUEUE, row["id"])
    return row


def claim_next():
    with engine.begin() as connection:
        now = now_ms()
        claimable = or_(
            runs.c.status == Status.QUEUED,
            and_(runs.c.status == Status.RUNNING, runs.c.lease_at_ms <= now),
        )
        query = select(runs).where(claimable).order_by(runs.c.created_at_ms, runs.c.id)
        row = connection.execute(query.limit(1).with_for_update(skip_locked=True)).mappings().first()
        if row is None:
            return None
        if row["attempts"] >= MAX_ATTEMPTS:
            connection.execute(runs.update().where(runs.c.id == row["id"]).values(
                status=Status.FAILED, finished_at_ms=now, claim=None, lease_at_ms=None,
                error="Execution lease expired repeatedly",
            ))
            record(connection, row["actor"], Action.COMPLETE, row["id"])
            return None
        claim = new_id()
        connection.execute(runs.update().where(runs.c.id == row["id"]).values(
            status=Status.RUNNING, attempts=row["attempts"] + 1, claim=claim, lease_at_ms=now + LEASE_MS,
        ))
        payload = connection.execute(select(inputs.c.payload).where(inputs.c.id == row["input_id"])).scalar_one()
        return row["id"], claim, row["actor"], payload


def finish(run_id: str, claim: str, actor: str, evidence=None, error=None) -> bool:
    with engine.begin() as connection:
        statement = runs.update().where(
            runs.c.id == run_id, runs.c.claim == claim, runs.c.status == Status.RUNNING,
        ).values(
            status=Status.FAILED if error else Status.SUCCEEDED, finished_at_ms=now_ms(),
            claim=None, lease_at_ms=None, error=error,
        )
        if connection.execute(statement).rowcount != 1:
            return False
        if error is None:
            # The terminal status and both evidence tiers are written in this
            # single transaction. Any reader that sees ``succeeded`` therefore
            # also sees the evidence committed alongside that same status.
            connection.execute(results.insert().values(
                run_id=run_id, checksum=checksum(evidence), evidence=evidence,
            ))
        record(connection, actor, Action.COMPLETE, run_id)
        return True


def _snapshot_query():
    return select(*public, results.c.evidence, results.c.checksum).select_from(
        runs.outerjoin(results, runs.c.id == results.c.run_id)
    )


def read_snapshot(connection, run_id: str):
    """The run row exactly as one MVCC snapshot shows it, or ``None``."""
    row = connection.execute(_snapshot_query().where(runs.c.id == run_id)).mappings().first()
    return dict(row) if row else None


def consistent(row: dict) -> bool:
    """A successful snapshot must carry both evidence tiers from one commit."""
    if row["status"] != Status.SUCCEEDED:
        return True
    if row["evidence"] is None or row["checksum"] != checksum(row["evidence"]):
        return False
    return all(isinstance(row["evidence"].get(tier), dict) for tier in EVIDENCE_TIERS)


def list_runs(limit: int, offset: int):
    query = select(*public).order_by(runs.c.created_at_ms.desc(), runs.c.id.desc())
    try:
        with replica_engine.connect() as connection:
            return [dict(row) for row in connection.execute(query.limit(limit).offset(offset)).mappings()]
    except SQLAlchemyError:
        # Listing carries no receipt; a standby outage simply falls through to
        # the primary, which raises if it is unreachable too.
        with engine.connect() as connection:
            return [dict(row) for row in connection.execute(query.limit(limit).offset(offset)).mappings()]
