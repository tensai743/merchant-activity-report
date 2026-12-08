# AI use note

**Tool used:** GitHub Copilot (Claude) to discuss the brief, draft the pandas pipeline, the check script and this documentation.

**What I checked myself:**
- Read all three CSVs and identified the problems by hand (repeat T008, corrected T006, late refund R005, pending R009, invalid X001-X004, M104 risk history, M105 screening history, orphan M999).
- Recomputed key numbers by hand and compared with the output: M104 = 500 / 1200 = 41.7%; M102 sales = 100 + 150 + 175 = 425 (after correction), refunds 100 = 23.5%; row counts 42 = 36 + 6.
- Confirmed the source CSVs are unchanged (checksums before/after the run).
- Ran `run_pipeline.py` and `check_outputs.py` end to end.
- Reviewed and chose the design decisions (latest `loaded_at` wins, point-in-time risk, latest screening, median-based review flag) and can explain each.
