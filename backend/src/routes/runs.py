from fastapi import APIRouter, Depends, HTTPException, Query, Response

from src.constants import Status
from src.repositories.batches import read_batch
from src.repositories.runs import enqueue, list_runs
from src.schemas.jobs import RunCreate
from src.security.access import Actor, actor, can_write
from src.security.receipts import ReceiptError, issue, parse
from src.services.evidence import make_export
from src.services.lookup import Conflict, RunNotFound, Unavailable, lookup
from src.services.profile import describe


router = APIRouter(prefix="/api/runs", tags=["runs"])


@router.get("", dependencies=[Depends(actor)])
def index(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    return {"items": list_runs(limit, offset), "limit": limit, "offset": offset}


@router.post("", status_code=202)
def submit(body: RunCreate, current: Actor = Depends(can_write)):
    input_id = str(body.input_id)
    if read_batch(input_id) is None:
        raise HTTPException(404, "Input batch not found")
    row = enqueue(input_id, current.email)
    # The acceptance receipt precedes any worker touch, so replaying it from
    # another terminal can never show less than the queued status promised.
    # The run fields stay flat for clients that already read them.
    return {**row, "receipt": issue(row["id"], row["status"])}


def resolve(run_id: str, receipt_token: str | None):
    receipt = None
    if receipt_token is not None:
        try:
            receipt = parse(receipt_token)
        except ReceiptError as error:
            raise HTTPException(400, "Invalid receipt") from error
        if receipt.run_id != run_id:
            raise HTTPException(400, "Receipt belongs to a different run")
    try:
        return lookup(run_id, receipt)
    except RunNotFound as error:
        raise HTTPException(404, "Run not found") from error
    except Conflict as error:
        raise HTTPException(409, "Stored run is older than the receipt") from error
    except Unavailable as error:
        raise HTTPException(503, "Run status temporarily unavailable") from error


@router.get("/{run_id}", dependencies=[Depends(actor)])
def detail(
    run_id: str,
    receipt: str | None = Query(None, description="Receipt from acceptance or completion"),
):
    answer = resolve(run_id, receipt)
    # Hand back a receipt for the status actually served, so a caller retrying
    # after an error is backed by the newest verified status.
    return {**answer.row, "source": answer.source, "receipt": issue(run_id, answer.row["status"])}


@router.get("/{run_id}/export", dependencies=[Depends(actor)])
def export(
    run_id: str,
    receipt: str | None = Query(None, description="Receipt from acceptance or completion"),
):
    answer = resolve(run_id, receipt)
    run = answer.row
    if run["status"] != Status.SUCCEEDED:
        raise HTTPException(409, "Evidence is available after successful execution")
    return Response(
        make_export(describe(), run), media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{run_id}.json"'},
    )
