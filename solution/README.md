# Merchant Activity Report

## Run
```
cd solution
pip install pandas        # pandas 2.x, Python 3.10+
python run_pipeline.py    # reads ../source_data (read-only), writes ./output
python check_outputs.py   # asserts on key assumptions
```
Options: `--source <dir>` `--out <dir>`.

## Outputs (`output/`)
| File | Content |
|---|---|
| `clean_transactions.csv` | One chosen version of each valid transaction, with merchant name and `risk_level_at_txn` |
| `quarantine_transactions.csv` | Every set-aside row with `source_row` (line in the CSV) and `reject_reason` |
| `quarantine_screening.csv` | Screening rows set aside (unknown merchant) |
| `merchant_summary.csv` | Completed sales/refunds, refund-to-sales %, pending refunds kept separate, current risk, latest screening, review flag |
| `findings.md` | Findings from the report |
| `run_summary.json` | Rows read / kept / repeated / superseded / set aside, by reason |

Row reconciliation is asserted: 42 read = 36 kept + 6 set aside.

## Decisions
- **Repeated IDs:** keep the row with the latest `loaded_at` per `transaction_id` (ties: later file row). `T008` is an identical repeat (`DUPLICATE_EXACT_REPEAT`). `T006` was corrected 150 -> 175; the 175 row is used and the old one is kept in quarantine as `SUPERSEDED_BY_LATER_VERSION`.
- **Late-arriving refund:** `R005` (happened 2026-01-26, loaded 2026-03-02) is included and counted by `transaction_date`. A run made before 2026-03-02 would show a lower refund rate for M104 (41.7% now, 16.7% without it); `loaded_at` is what makes this explainable.
- **Risk level:** point-in-time join, the level whose `valid_from`..`valid_to` contains the transaction date (M104 was MEDIUM in 2024, HIGH from 2025, so all 2026 activity is HIGH). The summary shows risk current as of the latest transaction date in the data.
- **Current screening:** newest `checked_at` per merchant (M105: POSSIBLE_MATCH on 01-20 is superseded by CLEAR on 02-05). `POSSIBLE_MATCH` and `CONFIRMED_MATCH` are never merged.
- **Pending refunds** (R009) are reported in `pending_refunds_usd` and excluded from completed refunds and the %.
- **Review flag:** refund % above the median merchant AND (HIGH risk OR POSSIBLE/CONFIRMED match). Median chosen over the portfolio mean (23.6%), which would just miss Cedar Goods (23.5%). It only prioritises review; it says nothing about wrongdoing.
- **Everything is read as text first** so bad values reach quarantine instead of crashing the job.

## Rows set aside and what I would ask the business
| Row | Reason | Question |
|---|---|---|
| X001 | amount = `unknown` | What is the real amount? |
| X002 | missing merchant_id | Which merchant? |
| X003 | type `REVERSAL?` | Is this a refund, chargeback or error? Sign convention? |
| X004 | merchant M999 not in merchant list (and it refunds T001, which belongs to M101) | Is M999 a new merchant, or is the refund misattributed? |
| Screening S010 | merchant M999 unknown | Same as above |

## Assumptions
- Amounts are all USD and positive; refunds are positive amounts.
- Report totals are all-time over the supplied data (no reporting period given).
- A refund must point to an existing valid sale of the same merchant.
- "Current" risk = valid on the latest transaction date, not today's date (the data is fictional).

## At larger scale (billions of rows, every 30 minutes)
- Ingest incrementally (Auto Loader / `loaded_at` watermark) into an append-only Delta bronze table; keep raw immutable.
- Dedupe with `row_number()` over `transaction_id ORDER BY loaded_at DESC` inside each batch, then `MERGE` into the silver table on `transaction_id`; keep superseded versions in a history/quarantine table.
- Partition by `transaction_date`, cluster on `merchant_id`. Reprocess a lookback window for late data; MERGE keeps reruns idempotent.
- Broadcast the small merchant dimension for the range (SCD2) join; watch for skewed merchants.
- Update summaries incrementally for affected merchants only (materialised view / streaming aggregate) rather than recomputing everything.
- Data-quality expectations with a quarantine table, per-run metrics and alerts on quarantine rate.
- If risk history can be corrected retroactively, add system-time columns (bitemporal) so past reports are reproducible and only affected transactions are re-joined.
- The logic maps directly to PySpark (window functions replace sort + tail).

## Limitations
Tiny data, so the median threshold and rates are illustrative. A few checks, not a full test suite.
