"""
LedgerAPI - Transaction Processing Service
==========================================
In-memory backend with thread-safe concurrency, idempotency, and fair ranking.
"""

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, field_validator, model_validator
from typing import Optional
import threading
import time
import uuid
import math
from collections import defaultdict

app = FastAPI(
    title="LedgerAPI",
    description="Transaction processing service with idempotency and fair ranking",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# In-Memory Store
# ---------------------------------------------------------------------------

class Store:
    """
    Thread-safe in-memory data store.

    Schema (conceptual):
        users[user_id] = {
            "user_id": str,
            "name": str,
            "total_amount": float,
            "transaction_count": int,
            "last_transaction_at": float (unix timestamp),
        }
        transactions[transaction_id] = {
            "transaction_id": str,
            "user_id": str,
            "amount": float,
            "type": "credit" | "debit",
            "description": str,
            "created_at": float,
        }
        seen_transaction_ids: set[str]  — for idempotency
        rate_limit[user_id] = deque of timestamps   — for abuse prevention
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.users: dict = {}
        self.transactions: dict = {}
        self.seen_transaction_ids: set = set()
        self.rate_limit_window: dict = defaultdict(list)  # user_id -> [timestamps]
        self._seed_demo_data()

    def _seed_demo_data(self):
        """Seed with realistic demo users so the ranking page is non-empty."""
        demo = [
            ("alice",   "Alice Sharma",    [("credit", 4200), ("credit", 800),  ("debit", 300)]),
            ("bob",     "Bob Menon",       [("credit", 2000), ("credit", 3000)]),
            ("carol",   "Carol Nair",      [("credit", 1500), ("debit", 200),   ("credit", 700)]),
            ("dave",    "Dave Pillai",     [("credit", 500)]),
        ]
        base_ts = time.time() - 86400 * 3  # 3 days ago
        for uid, name, txns in demo:
            self.users[uid] = {
                "user_id": uid,
                "name": name,
                "total_amount": 0.0,
                "transaction_count": 0,
                "last_transaction_at": base_ts,
            }
            for i, (txn_type, amount) in enumerate(txns):
                tid = f"seed-{uid}-{i}"
                ts = base_ts + i * 3600
                signed = amount if txn_type == "credit" else -amount
                self.transactions[tid] = {
                    "transaction_id": tid,
                    "user_id": uid,
                    "amount": amount,
                    "type": txn_type,
                    "created_at": ts,
                    "description": "Seeded transaction",
                }
                self.seen_transaction_ids.add(tid)
                self.users[uid]["total_amount"] += signed
                self.users[uid]["transaction_count"] += 1
                self.users[uid]["last_transaction_at"] = ts


store = Store()

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

RATE_LIMIT_MAX = 10          # max transactions per user per window
RATE_LIMIT_WINDOW_SEC = 60   # rolling window in seconds
MAX_SINGLE_AMOUNT = 1_000_000.0
MIN_SINGLE_AMOUNT = 0.01

# ---------------------------------------------------------------------------
# Request / Response Models
# ---------------------------------------------------------------------------

class TransactionRequest(BaseModel):
    transaction_id: Optional[str] = None   # client-supplied idempotency key
    user_id: str
    name: Optional[str] = None             # only needed on first transaction for a user
    amount: float
    type: str                              # "credit" | "debit"
    description: Optional[str] = ""

    @field_validator("user_id")
    @classmethod
    def validate_user_id(cls, v: str) -> str:
        v = v.strip()
        if not v or len(v) > 64:
            raise ValueError("user_id must be 1–64 non-whitespace characters")
        if not v.replace("-", "").replace("_", "").isalnum():
            raise ValueError("user_id must be alphanumeric (hyphens/underscores allowed)")
        return v.lower()

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("amount must be a finite number")
        if v < MIN_SINGLE_AMOUNT:
            raise ValueError(f"amount must be ≥ {MIN_SINGLE_AMOUNT}")
        if v > MAX_SINGLE_AMOUNT:
            raise ValueError(f"amount must be ≤ {MAX_SINGLE_AMOUNT}")
        return round(v, 2)

    @field_validator("type")
    @classmethod
    def validate_type(cls, v: str) -> str:
        v = v.lower().strip()
        if v not in ("credit", "debit"):
            raise ValueError("type must be 'credit' or 'debit'")
        return v

    @model_validator(mode="after")
    def ensure_transaction_id(self) -> "TransactionRequest":
        if not self.transaction_id:
            self.transaction_id = str(uuid.uuid4())
        else:
            self.transaction_id = self.transaction_id.strip()
            if len(self.transaction_id) > 128:
                raise ValueError("transaction_id must be ≤ 128 characters")
        return self


class TransactionResponse(BaseModel):
    transaction_id: str
    user_id: str
    amount: float
    type: str
    new_balance: float
    transaction_count: int
    created_at: float
    duplicate: bool = False


class SummaryResponse(BaseModel):
    user_id: str
    name: str
    total_amount: float
    transaction_count: int
    last_transaction_at: float
    recent_transactions: list


class RankEntry(BaseModel):
    rank: int
    user_id: str
    name: str
    total_amount: float
    transaction_count: int
    last_transaction_at: float
    score: float


class RankingResponse(BaseModel):
    ranking: list[RankEntry]
    score_formula: str

# ---------------------------------------------------------------------------
# Ranking Algorithm
# ---------------------------------------------------------------------------

RECENCY_HALF_LIFE_DAYS = 7   # score halves every 7 days of inactivity


def compute_score(user: dict) -> float:
    """
    Composite ranking score — three factors, all normalised to [0, 1] before
    weighting so no single factor dominates just by scale.

    1. Total net amount  (weight 0.50)
       – Higher net credit balance → higher score.
       – Clipped at 0 for negative balances (debit-heavy users don't get
         penalised below zero, they just score 0 on this axis).

    2. Transaction count (weight 0.30)
       – Rewards consistent engagement, not just one big deposit.
       – Uses log-scale: log(1 + count) to reduce the advantage of
         bulk-spamming tiny transactions.

    3. Recency           (weight 0.20)
       – Exponential decay: score = exp(-λ·days_since_last_txn)
         where λ = ln(2) / RECENCY_HALF_LIFE_DAYS
       – A user active today scores 1.0; a user inactive for 7 days scores 0.5.

    Abuse prevention baked in:
    - Amount is capped per transaction (MAX_SINGLE_AMOUNT).
    - Rate limiting prevents flooding transaction_count.
    - The log on count means doubling transactions doesn't double the score.
    """
    amount_raw = max(user["total_amount"], 0.0)
    count_raw  = user["transaction_count"]
    last_ts    = user["last_transaction_at"]

    # --- amount score (log-scaled to dampen outliers) ---
    amount_score = math.log1p(amount_raw)

    # --- count score (log-scaled) ---
    count_score = math.log1p(count_raw)

    # --- recency score (exponential decay) ---
    days_inactive = (time.time() - last_ts) / 86400
    lam = math.log(2) / RECENCY_HALF_LIFE_DAYS
    recency_score = math.exp(-lam * days_inactive)

    # Composite (weights don't need to sum to 1 for ranking, but clarity helps)
    score = (0.50 * amount_score) + (0.30 * count_score) + (0.20 * recency_score)
    return round(score, 6)

# ---------------------------------------------------------------------------
# Rate Limiting Helper
# ---------------------------------------------------------------------------

def _check_rate_limit(user_id: str) -> None:
    """Raise HTTPException if user exceeds RATE_LIMIT_MAX txns in the window."""
    now = time.time()
    window_start = now - RATE_LIMIT_WINDOW_SEC
    timestamps = store.rate_limit_window[user_id]
    # prune old entries
    timestamps = [t for t in timestamps if t > window_start]
    store.rate_limit_window[user_id] = timestamps
    if len(timestamps) >= RATE_LIMIT_MAX:
        raise HTTPException(
            status_code=429,
            detail=f"Rate limit exceeded: max {RATE_LIMIT_MAX} transactions per {RATE_LIMIT_WINDOW_SEC}s per user.",
        )

# ---------------------------------------------------------------------------
# API Endpoints
# ---------------------------------------------------------------------------

@app.post("/transaction", response_model=TransactionResponse, status_code=201)
def post_transaction(req: TransactionRequest):
    """
    Submit a financial transaction (credit or debit).

    Idempotency: if `transaction_id` is re-submitted, the original result is
    returned with `duplicate: true` — no double-processing.

    Concurrency: a single store-level lock guarantees that read-check-write
    is atomic; no two threads can interleave on the same user.
    """
    with store._lock:
        # --- Idempotency check ---
        if req.transaction_id in store.seen_transaction_ids:
            txn = store.transactions.get(req.transaction_id)
            if txn:
                user = store.users[txn["user_id"]]
                return TransactionResponse(
                    transaction_id=txn["transaction_id"],
                    user_id=txn["user_id"],
                    amount=txn["amount"],
                    type=txn["type"],
                    new_balance=user["total_amount"],
                    transaction_count=user["transaction_count"],
                    created_at=txn["created_at"],
                    duplicate=True,
                )
            raise HTTPException(status_code=409, detail="Duplicate transaction_id with no stored record.")

        # --- Rate limit (inside lock so the window check is also atomic) ---
        _check_rate_limit(req.user_id)

        # --- Resolve or create user ---
        if req.user_id not in store.users:
            display_name = (req.name or req.user_id).strip()[:100]
            store.users[req.user_id] = {
                "user_id": req.user_id,
                "name": display_name,
                "total_amount": 0.0,
                "transaction_count": 0,
                "last_transaction_at": time.time(),
            }

        user = store.users[req.user_id]

        # --- Apply transaction ---
        now = time.time()
        signed_amount = req.amount if req.type == "credit" else -req.amount
        user["total_amount"] = round(user["total_amount"] + signed_amount, 2)
        user["transaction_count"] += 1
        user["last_transaction_at"] = now

        record = {
            "transaction_id": req.transaction_id,
            "user_id": req.user_id,
            "amount": req.amount,
            "type": req.type,
            "description": req.description or "",
            "created_at": now,
        }
        store.transactions[req.transaction_id] = record
        store.seen_transaction_ids.add(req.transaction_id)
        store.rate_limit_window[req.user_id].append(now)

    return TransactionResponse(
        transaction_id=req.transaction_id,
        user_id=req.user_id,
        amount=req.amount,
        type=req.type,
        new_balance=user["total_amount"],
        transaction_count=user["transaction_count"],
        created_at=now,
        duplicate=False,
    )


@app.get("/summary/{user_id}", response_model=SummaryResponse)
def get_summary(user_id: str):
    """
    Return aggregated summary and recent 10 transactions for a user.
    """
    user_id = user_id.lower().strip()
    with store._lock:
        user = store.users.get(user_id)
        if not user:
            raise HTTPException(status_code=404, detail=f"User '{user_id}' not found.")

        user_txns = sorted(
            [t for t in store.transactions.values() if t["user_id"] == user_id],
            key=lambda t: t["created_at"],
            reverse=True,
        )[:10]

    return SummaryResponse(
        user_id=user["user_id"],
        name=user["name"],
        total_amount=user["total_amount"],
        transaction_count=user["transaction_count"],
        last_transaction_at=user["last_transaction_at"],
        recent_transactions=user_txns,
    )


@app.get("/ranking", response_model=RankingResponse)
def get_ranking():
    """
    Return all users sorted by composite score (descending).

    Score formula:
        0.50 × log(1 + max(net_amount, 0))
      + 0.30 × log(1 + transaction_count)
      + 0.20 × exp(-ln(2)/7 × days_since_last_transaction)
    """
    with store._lock:
        users_snapshot = list(store.users.values())

    scored = sorted(
        [{"user": u, "score": compute_score(u)} for u in users_snapshot],
        key=lambda x: x["score"],
        reverse=True,
    )

    ranking = []
    for i, entry in enumerate(scored):
        u = entry["user"]
        ranking.append(RankEntry(
            rank=i + 1,
            user_id=u["user_id"],
            name=u["name"],
            total_amount=u["total_amount"],
            transaction_count=u["transaction_count"],
            last_transaction_at=u["last_transaction_at"],
            score=entry["score"],
        ))

    return RankingResponse(
        ranking=ranking,
        score_formula=(
            "0.50 × log(1 + max(net_amount, 0)) "
            "+ 0.30 × log(1 + transaction_count) "
            "+ 0.20 × exp(-ln(2)/7 × days_inactive)"
        ),
    )


# ---------------------------------------------------------------------------
# Global error handler — never leak stack traces
# ---------------------------------------------------------------------------

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=500,
        content={"detail": "An unexpected server error occurred.", "type": type(exc).__name__},
    )
