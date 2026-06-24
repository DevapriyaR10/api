"""
stress_test.py — Concurrent duplicate-submission test
======================================================
Fires 20 threads all sending the SAME transaction_id simultaneously.
Expected: exactly one transaction recorded, balance updated once only.
Run: python stress_test.py  (while uvicorn is running on :8000)
"""

import threading
import requests
import json

API = "http://localhost:8000"
TXN_ID = "stress-test-idem-key-001"
THREADS = 20
results = []
lock = threading.Lock()

def send():
    resp = requests.post(f"{API}/transaction", json={
        "transaction_id": TXN_ID,
        "user_id": "stress_user",
        "name": "Stress Tester",
        "amount": 1000,
        "type": "credit",
        "description": "concurrent duplicate test",
    })
    with lock:
        results.append((resp.status_code, resp.json()))

threads = [threading.Thread(target=send) for _ in range(THREADS)]
for t in threads: t.start()
for t in threads: t.join()

accepted  = [r for r in results if r[0] == 201 and not r[1].get("duplicate")]
duplicate = [r for r in results if r[0] == 201 and r[1].get("duplicate")]
errors    = [r for r in results if r[0] not in (200, 201)]

print(f"Total threads : {THREADS}")
print(f"Accepted (new): {len(accepted)}   ← must be exactly 1")
print(f"Duplicates    : {len(duplicate)}   ← must be {THREADS - 1}")
print(f"Errors        : {len(errors)}")

# Verify balance was only applied once
summary = requests.get(f"{API}/summary/stress_user").json()
print(f"\nBalance       : {summary['total_amount']}   ← must be 1000.0")
print(f"Txn count     : {summary['transaction_count']}   ← must be 1")

assert len(accepted) == 1,  "More than one transaction was accepted!"
assert summary["total_amount"] == 1000.0, "Balance was applied more than once!"
print("\n✓ Concurrency test passed — no double-processing.")
