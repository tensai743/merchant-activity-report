"""Merchant activity report - local pandas pipeline.

Usage: python run_pipeline.py [--source ../source_data] [--out output]
Source CSVs are only read, never modified.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

VALID_TYPES = {"SALE", "REFUND"}
VALID_STATUSES = {"COMPLETED", "PENDING"}


def read_csv(path: Path) -> pd.DataFrame:
    # Everything as string so bad values ("unknown") survive to be quarantined, not crash.
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df = df.apply(lambda c: c.str.strip())
    df.insert(0, "source_row", range(2, len(df) + 2))  # line number in file (header = 1)
    return df


def dedupe(tx: pd.DataFrame):
    """Keep the version with latest loaded_at per transaction_id; set the rest aside."""
    tx = tx.copy()
    tx["_loaded"] = pd.to_datetime(tx["loaded_at"], utc=True, errors="coerce")
    tx = tx.sort_values(["transaction_id", "_loaded", "source_row"], na_position="first")
    tx["_rank_from_end"] = tx.groupby("transaction_id").cumcount(ascending=False)
    kept = tx[tx["_rank_from_end"] == 0].copy()
    older = tx[tx["_rank_from_end"] > 0].copy()
    cols = ["amount_usd", "type", "merchant_id", "status", "transaction_date", "original_transaction_id"]
    latest = kept.set_index("transaction_id")
    if len(older):
        same = older.apply(lambda r: all(r[c] == latest.at[r["transaction_id"], c] for c in cols), axis=1)
        older["reject_reason"] = same.map(
            {True: "DUPLICATE_EXACT_REPEAT", False: "SUPERSEDED_BY_LATER_VERSION"})
    else:
        older["reject_reason"] = pd.Series(dtype=str)
    return kept.drop(columns=["_rank_from_end"]), older.drop(columns=["_rank_from_end", "_loaded"])


def validate(kept: pd.DataFrame, merchants: pd.DataFrame):
    df = kept.copy()
    df["amount"] = pd.to_numeric(df["amount_usd"], errors="coerce")
    df["txn_date"] = pd.to_datetime(df["transaction_date"], errors="coerce")
    known = set(merchants["merchant_id"])
    sales = df[df["type"] == "SALE"].set_index("transaction_id")

    def reason(r):
        if r["merchant_id"] == "":
            return "MISSING_MERCHANT_ID"
        if r["type"] not in VALID_TYPES:
            return "UNKNOWN_TYPE"
        if pd.isna(r["amount"]) or r["amount"] <= 0:
            return "INVALID_AMOUNT"
        if r["status"] not in VALID_STATUSES:
            return "UNKNOWN_STATUS"
        if pd.isna(r["txn_date"]) or pd.isna(r["_loaded"]):
            return "INVALID_DATE"
        if r["merchant_id"] not in known:
            return "UNKNOWN_MERCHANT"
        if r["type"] == "REFUND":
            o = r["original_transaction_id"]
            if o == "" or o not in sales.index:
                return "REFUND_ORIGINAL_NOT_FOUND"
            if sales.at[o, "merchant_id"] != r["merchant_id"]:
                return "REFUND_MERCHANT_MISMATCH"
        return None

    df["reject_reason"] = df.apply(reason, axis=1)
    bad = df[df["reject_reason"].notna()]
    good = df[df["reject_reason"].isna()].drop(columns=["reject_reason"])
    return good, bad


def attach_risk(clean: pd.DataFrame, merchants: pd.DataFrame) -> pd.DataFrame:
    """Point-in-time join: risk level whose [valid_from, valid_to] contains transaction_date."""
    m = merchants.copy()
    m["valid_from"] = pd.to_datetime(m["valid_from"])
    m["valid_to"] = pd.to_datetime(m["valid_to"].replace("", pd.NA)).fillna(pd.Timestamp.max)
    j = clean[["transaction_id", "merchant_id", "txn_date"]].merge(m, on="merchant_id", how="left")
    j = j[(j["txn_date"] >= j["valid_from"]) & (j["txn_date"] <= j["valid_to"])]
    j = j[["transaction_id", "merchant_name", "risk_level"]].rename(columns={"risk_level": "risk_level_at_txn"})
    out = clean.merge(j, on="transaction_id", how="left")
    out["risk_level_at_txn"] = out["risk_level_at_txn"].fillna("NO_RISK_RECORD_FOR_DATE")
    return out


def latest_screening(scr: pd.DataFrame, merchants: pd.DataFrame):
    s = scr.copy()
    s["_checked"] = pd.to_datetime(s["checked_at"], utc=True, errors="coerce")
    is_orphan = ~s["merchant_id"].isin(set(merchants["merchant_id"]))
    orphan = s[is_orphan].drop(columns="_checked").assign(reject_reason="UNKNOWN_MERCHANT")
    s = s[~is_orphan].sort_values(["merchant_id", "_checked", "screening_id"])
    latest = s.groupby("merchant_id").tail(1)
    latest = latest[["merchant_id", "screening_id", "result", "checked_at"]].rename(
        columns={"screening_id": "latest_screening_id", "result": "latest_screening_result",
                 "checked_at": "latest_screening_checked_at"})
    return latest, orphan


def summarize(clean, merchants, latest_scr):
    comp = clean[clean["status"] == "COMPLETED"]
    pend = clean[clean["status"] == "PENDING"]

    def tot(df, typ):
        return df[df["type"] == typ].groupby("merchant_id")["amount"].sum()

    # "current" risk = level valid on the latest transaction date in the data
    as_of = clean["txn_date"].max()
    m = merchants.copy()
    m["_from"] = pd.to_datetime(m["valid_from"])
    m["_to"] = pd.to_datetime(m["valid_to"].replace("", pd.NA)).fillna(pd.Timestamp.max)
    cur = m[(m["_from"] <= as_of) & (m["_to"] >= as_of)][["merchant_id", "merchant_name", "risk_level"]]
    s = cur.rename(columns={"risk_level": "risk_level_current"}).set_index("merchant_id")
    s["completed_sales_usd"] = tot(comp, "SALE")
    s["completed_refunds_usd"] = tot(comp, "REFUND")
    s["pending_refunds_usd"] = tot(pend, "REFUND")
    s["pending_sales_usd"] = tot(pend, "SALE")
    s = s.fillna(0.0).reset_index()
    s["refund_to_sales_pct"] = (s["completed_refunds_usd"] / s["completed_sales_usd"] * 100).where(
        s["completed_sales_usd"] > 0).round(2)
    s = s.merge(latest_scr, on="merchant_id", how="left")
    s["latest_screening_result"] = s["latest_screening_result"].fillna("NO_SCREENING")
    s["data_as_of_date"] = as_of.date().isoformat()

    avg = tot(comp, "REFUND").sum() / tot(comp, "SALE").sum() * 100
    s["above_portfolio_refund_pct"] = s["refund_to_sales_pct"] > s["refund_to_sales_pct"].median()
    # Prioritisation aid only, not a conclusion about the merchant.
    s["review_flag"] = (s["above_portfolio_refund_pct"]
                        & ((s["risk_level_current"] == "HIGH")
                           | s["latest_screening_result"].isin(["POSSIBLE_MATCH", "CONFIRMED_MATCH"])))
    return s.sort_values("refund_to_sales_pct", ascending=False).reset_index(drop=True), avg


def write_findings(s, avg, clean, path: Path):
    top = s.iloc[0]
    lines = [
        "# Findings (prioritisation aid only - not evidence of wrongdoing)\n",
        f"Portfolio refund-to-sales rate (completed only): **{avg:.1f}%**.\n",
        f"1. **Highest refund rate:** {top.merchant_name} ({top.merchant_id}) at "
        f"{top.refund_to_sales_pct:.1f}% ({top.completed_refunds_usd:.0f} of {top.completed_sales_usd:.0f} USD), "
        f"risk {top.risk_level_current}, screening {top.latest_screening_result}.",
        "2. **Above-median refund rate AND (HIGH risk or POSSIBLE/CONFIRMED match):**",
    ]
    for r in s[s["review_flag"]].itertuples():
        lines.append(f"   - {r.merchant_name} ({r.merchant_id}): {r.refund_to_sales_pct:.1f}%, "
                     f"risk {r.risk_level_current}, screening {r.latest_screening_result}")
    lag = clean["_loaded"].dt.tz_localize(None) - clean["txn_date"]
    for r in clean[(clean["type"] == "REFUND") & (lag > pd.Timedelta(days=7))].itertuples():
        lines.append(f"3. **Late-arriving refund:** {r.transaction_id} ({r.merchant_id}, {r.amount:.0f} USD) happened "
                     f"{r.transaction_date} but loaded {r.loaded_at}; included, so earlier runs showed a lower refund rate.")
    for r in s[s["pending_refunds_usd"] > 0].itertuples():
        lines.append(f"4. **Pending refunds kept separate:** {r.merchant_name} has {r.pending_refunds_usd:.0f} USD "
                     f"pending (not in refund %).")
    lines.append("5. POSSIBLE_MATCH and CONFIRMED_MATCH are separate values; neither implies guilt.")
    path.write_text("\n".join(lines) + "\n")


def main():
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default=str(here.parent / "source_data"))
    ap.add_argument("--out", default=str(here / "output"))
    a = ap.parse_args()
    src, out = Path(a.source), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    tx = read_csv(src / "transactions.csv")
    merchants = read_csv(src / "merchants.csv")
    scr = read_csv(src / "screening_results.csv")

    kept, dups = dedupe(tx)
    good, bad = validate(kept, merchants)
    clean = attach_risk(good, merchants)
    latest_scr, orphan_scr = latest_screening(scr, merchants)
    summary, avg = summarize(clean, merchants, latest_scr)

    base = ["source_row", "transaction_id", "merchant_id", "type", "transaction_date", "loaded_at",
            "amount_usd", "status", "original_transaction_id"]
    clean_out = clean.sort_values("source_row")[base + ["merchant_name", "risk_level_at_txn"]]
    quarantine = pd.concat([dups[base + ["reject_reason"]], bad[base + ["reject_reason"]]]).sort_values("source_row")

    clean_out.to_csv(out / "clean_transactions.csv", index=False)
    quarantine.to_csv(out / "quarantine_transactions.csv", index=False)
    orphan_scr.to_csv(out / "quarantine_screening.csv", index=False)
    summary.to_csv(out / "merchant_summary.csv", index=False)
    write_findings(summary, avg, clean, out / "findings.md")

    reasons = quarantine["reject_reason"]
    run = {
        "transactions_read": len(tx),
        "transactions_kept": len(clean_out),
        "transactions_repeated_exact": int((reasons == "DUPLICATE_EXACT_REPEAT").sum()),
        "transactions_superseded_by_correction": int((reasons == "SUPERSEDED_BY_LATER_VERSION").sum()),
        "transactions_set_aside_invalid": len(bad),
        "set_aside_by_reason": reasons.value_counts().to_dict(),
        "pending_rows_kept": int((clean_out["status"] == "PENDING").sum()),
        "merchants_read": int(merchants["merchant_id"].nunique()),
        "merchant_risk_rows_read": len(merchants),
        "screening_rows_read": len(scr),
        "screening_rows_superseded_by_newer_check": len(scr) - len(latest_scr) - len(orphan_scr),
        "screening_rows_set_aside_unknown_merchant": len(orphan_scr),
    }
    assert run["transactions_read"] == run["transactions_kept"] + len(quarantine), "row reconciliation failed"
    (out / "run_summary.json").write_text(json.dumps(run, indent=2) + "\n")
    print(json.dumps(run, indent=2))
    print(summary[["merchant_id", "completed_sales_usd", "completed_refunds_usd", "pending_refunds_usd",
                   "refund_to_sales_pct", "risk_level_current", "latest_screening_result",
                   "review_flag"]].to_string(index=False))


if __name__ == "__main__":
    main()
