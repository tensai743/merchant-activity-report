"""Key-assumption checks. Run after the pipeline: python check_outputs.py"""
from pathlib import Path

import pandas as pd

out = Path(__file__).resolve().parent / "output"
clean = pd.read_csv(out / "clean_transactions.csv", dtype=str)
q = pd.read_csv(out / "quarantine_transactions.csv", dtype=str)
s = pd.read_csv(out / "merchant_summary.csv").set_index("merchant_id")

assert clean["transaction_id"].is_unique
assert clean.set_index("transaction_id").at["T006", "amount_usd"] == "175.00"  # correction wins
assert (q["transaction_id"] == "T008").sum() == 1 and "T008" in set(clean["transaction_id"])
assert "R005" in set(clean["transaction_id"])  # late refund included
assert s.at["M104", "completed_refunds_usd"] == 500 and s.at["M104", "risk_level_current"] == "HIGH"
assert s.at["M106", "pending_refunds_usd"] == 25 and s.at["M106", "completed_refunds_usd"] == 150
assert s.at["M105", "latest_screening_result"] == "CLEAR"
assert s.at["M102", "latest_screening_result"] == "CONFIRMED_MATCH"
assert s.at["M104", "latest_screening_result"] == "POSSIBLE_MATCH"
assert set(q["transaction_id"]) == {"T006", "T008", "X001", "X002", "X003", "X004"}
assert len(clean) + len(q) == 42
print("all checks passed")
