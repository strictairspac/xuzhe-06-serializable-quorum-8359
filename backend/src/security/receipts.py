from dataclasses import dataclass

import jwt
from jwt import InvalidTokenError

from src.config import JWT_SECRET, PROJECT

# A receipt is a self-contained promise: the run id plus the status the writer
# had just committed. It needs no server-side state, so a terminal can replay
# it after a failed lookup. A distinct issuer keeps receipts from ever passing
# as access tokens; they deliberately carry no expiry so the same token keeps
# working across retries.
ISSUER = f"{PROJECT}/receipt"
STATUSES = frozenset({"queued", "running", "succeeded", "failed"})


class ReceiptError(Exception):
    pass


@dataclass(frozen=True)
class Receipt:
    run_id: str
    status: str


def issue(run_id: str, status: str) -> str:
    return jwt.encode(
        {"sub": run_id, "iss": ISSUER, "status": status},
        JWT_SECRET, algorithm="HS256",
    )


def parse(token: str) -> Receipt:
    try:
        claims = jwt.decode(
            token, JWT_SECRET, issuer=ISSUER, algorithms=["HS256"],
            options={"require": ["sub", "iss", "status"]},
        )
    except InvalidTokenError as error:
        raise ReceiptError("Malformed or forged receipt") from error
    status = claims["status"]
    if status not in STATUSES:
        raise ReceiptError("Malformed receipt status")
    return Receipt(str(claims["sub"]), status)
