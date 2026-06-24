# LedgerAPI

A transaction processing service with idempotency, thread-safe concurrency, multi-factor ranking, and abuse prevention — built with **FastAPI (Python)** and a single-page HTML/JS frontend.

---

## Quick Start

### Backend

```bash
cd backend
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

Interactive docs: http://localhost:8000/docs

### Frontend

Open `frontend/index.html` in any browser (no build step needed).  
Set the **API Base URL** field to `http://localhost:8000`.

---

## API Reference

### `POST /transaction`

Submit a credit or debit transaction for a user.

**Request body**

| Field            | Type   | Required | Notes |
|------------------|--------|----------|-------|
| `user_id`        | string | ✓        | Alphanumeric + hyphens/underscores, max 64 chars |
| `amount`         | float  | ✓        | 0.01 – 1,000,000 |
| `type`           | string | ✓        | `"credit"` or `"debit"` |
| `name`           | string |          | Display name — only used when creating a new user |
| `description`    | string |          | Free-text note |
| `transaction_id` | string |          | Client-supplied idempotency key (auto-generated UUID if omitted) |

**Response (201)**

```json
{
  "transaction_id": "abc-123",
  "user_id": "alice",
  "amount": 250.00,
  "type": "credit",
  "new_balance": 5450.00,
  "transaction_count": 7,
  "created_at": 1719123456.78,
  "duplicate": false
}
```

If the same `transaction_id` is submitted again, the original record is returned unchanged with `"duplicate": true` and HTTP 201 — **no money is moved twice**.

**Error cases**

| Situation | Status |
|-----------|--------|
| Invalid field values | 422 |
| Rate limit exceeded | 429 |
| Server error | 500 |

---

### `GET /summary/:userId`

Returns aggregate stats and the 10 most recent transactions for a user.

**Response (200)**

```json
{
  "user_id": "alice",
  "name": "Alice Sharma",
  "total_amount": 5450.00,
  "transaction_count": 7,
  "last_transaction_at": 1719123456.78,
  "recent_transactions": [...]
}
```

Returns 404 if the user does not exist.

---

### `GET /ranking`

Returns all users sorted by composite score (descending).

**Response (200)**

```json
{
  "ranking": [
    {
      "rank": 1,
      "user_id": "alice",
      "name": "Alice Sharma",
      "total_amount": 5450.00,
      "transaction_count": 7,
      "last_transaction_at": 1719123456.78,
      "score": 5.3421
    }
  ],
  "score_formula": "0.50 × log(1 + max(net_amount, 0)) + 0.30 × log(1 + transaction_count) + 0.20 × exp(-ln(2)/7 × days_inactive)"
}
```

---

## How Ranking is Calculated

The score combines **three independent signals**, each log- or decay-scaled to resist manipulation:

```
score = 0.50 × log(1 + max(net_amount, 0))
      + 0.30 × log(1 + transaction_count)
      + 0.20 × exp(-ln(2)/7 × days_since_last_transaction)
```

| Factor | Weight | Why |
|--------|--------|-----|
| Net credit balance | 50 % | Primary measure of financial activity |
| Transaction count | 30 % | Rewards consistent engagement over time |
| Recency | 20 % | Active users stay relevant; inactive ones decay |

**Manipulation resistance built in:**

- `log(1 + amount)` dampens the advantage of one giant deposit — doubling the amount does not double the score.
- `log(1 + count)` means spamming tiny transactions has diminishing returns (each extra txn adds less score than the last).
- The recency decay uses a **7-day half-life**: a user dormant for 7 days drops 50 % of their recency score. This prevents "park and forget" strategies.
- Negative balances are floored at 0 on the amount axis — heavy debiting does not create a negative score, but it also does not help.

---

## How Duplicate Requests are Prevented

Every transaction carries a `transaction_id` (UUID by default; client-supplied for idempotency).

**Flow:**

```
Receive request
    │
    ▼
transaction_id in seen_ids?
    ├── YES → return original result, duplicate: true   (no DB write)
    └── NO  → rate-limit check → write → add to seen_ids
```

The entire check-and-write is wrapped in a **single threading lock**, so two simultaneous requests with the same `transaction_id` cannot both pass the check — one will return the stored record, not process twice.

---

## How Concurrency is Handled

The in-memory store uses a single `threading.Lock`. Every operation that reads then writes — idempotency check, rate-limit check, balance update — acquires the lock for its entire duration.

This is intentionally simple and correct for a single-process service. For multi-process or distributed deployment the lock would be replaced with a database transaction or a Redis `SET NX` pattern, but the interface and guarantees remain the same.

---

## Abuse / Manipulation Prevention

| Mechanism | Detail |
|-----------|--------|
| **Rate limiting** | Max 10 transactions per user per 60-second rolling window. Returns 429 with a clear message. |
| **Amount cap** | Single transaction capped at ₹1,000,000. Prevents score inflation via one enormous credit. |
| **Log-scale scoring** | Spamming small transactions or one giant deposit yields diminishing score returns. |
| **Idempotency** | Re-sending a request never counts as a new transaction. |
| **Input validation** | Pydantic validators reject non-finite numbers, negative/zero amounts, invalid types, oversized strings. |

---

## Data Model (In-Memory)

```
users[user_id] = {
    user_id, name,
    total_amount,          # running net balance (credits − debits)
    transaction_count,     # total number of accepted transactions
    last_transaction_at    # unix timestamp of most recent transaction
}

transactions[transaction_id] = {
    transaction_id, user_id, amount, type,
    description, created_at
}

seen_transaction_ids: set   # O(1) idempotency lookup
rate_limit_window[user_id]: list[timestamp]   # rolling window timestamps
```

**Data flow for POST /transaction:**

1. Validate request with Pydantic.
2. Acquire store lock.
3. Check `transaction_id` in `seen_transaction_ids` → return early if duplicate.
4. Check rate limit window → raise 429 if exceeded.
5. Create user record if new.
6. Update `total_amount` and `transaction_count`.
7. Write transaction record and idempotency entry.
8. Release lock.
9. Return response.

---

## Assumptions / Mock Data

- The store is **seeded with four demo users** (alice, bob, carol, dave) with historical transactions so the ranking endpoint is non-empty on first load.
- Amounts are treated as **Indian Rupees** (₹) for display; the backend is currency-agnostic.
- In-memory storage means **data resets on server restart**. For production, swap the `Store` class for a PostgreSQL-backed implementation — all business logic is isolated in `main.py` and unchanged.
- Ranking scores use **absolute log values**, not percentile normalisation, so new users always start from zero and cannot artificially inflate their rank without real activity.

---

## Trade-offs and Limitations

| Trade-off | Decision |
|-----------|----------|
| In-memory vs DB | Chosen for simplicity and zero-dependency setup. Production would use PostgreSQL with `SELECT FOR UPDATE` for atomicity. |
| Single process lock | Correct and simple. Does not scale horizontally — would need Redis distributed lock or DB transactions. |
| Idempotency TTL | `seen_transaction_ids` grows indefinitely. Production would expire keys after e.g. 24 hours, matching payment processor conventions. |
| Score normalisation | Scores are absolute (not percentile-ranked), so their numeric values change as the user base grows. This is intentional — it reflects real growth. |
