# Module 6 — The Catalogue Pipeline: Submission

Files in this folder: `ingest.py` (the function), `test_ingest.py` (26 tests), `catalogue_2026-12-0{6,7,8}.csv` (inputs), `run_output.txt` (raw output of `python3 ingest.py`), `product_index.json` (index after the four runs).

---

## 1. Design sheet: `catalogue` pipeline (knowledge pipeline)

**Design decision first.** The export is one source with two destinations. Descriptions and return rules change slowly and are searched by meaning, so they go into the **product index**. Price and stock change by the minute and must be exact, so they are **never indexed**. The assistant reads them live from the pricing and stock services (Topic 1).

| Field | Answer |
|---|---|
| **Owner** | **Content: Merchandising team**. They own the catalogue data and fix rejected rows. **Pipeline: AI platform team**. They own the code, the schedule and the on-call. Both are told when it breaks, because the content owner and the pipeline owner are different teams. |
| **Source** | Merchandising's nightly CSV export, written at 01:00 to a shared drop location as `catalogue_YYYY-MM-DD.csv`. It is a full snapshot: every live product, one row per SKU. |
| **Schema** | **Arrive (9 columns):** `sku, name, category, description, returnable, return_window_days, price_inr, stock, updated_at`.<br>**Into the product index (key `sku`, plus 5 fields and a hash):** `name, category, description, returnable (bool), return_window_days (int)`, and `hash`, a SHA-256 of those five fields.<br>**`price_inr`, `stock`:** not stored and not validated. The pricing service and stock service stay the source of truth, and the assistant calls them live at question time.<br>**`updated_at`:** not stored and not used for change detection. It goes to the run log only, to measure source freshness.<br>**Rejected rows:** go to the dead-letter table (raw row, file, row number, reason). The report lists them with their reason.<br>**Reference data:** the category list (Audio, Bags, Footwear, Home, Kitchen) is owned by Merchandising and is reloaded in full each run (it is tiny). |
| **Destination(s)** | 1. **Product index** (knowledge base, RAG). Only `new` and `changed` rows are written, so only those get re-chunked and re-embedded, and `deleted` SKUs have their chunks removed.<br>2. **Run report / audit log**: one record per run and per row (status and reason) for the dashboard and for replay.<br>3. **Dead-letter table** for rejected rows.<br>4. **Not a destination:** price and stock. They are read live from the pricing and stock services, never copied to the index. |
| **Cadence** | **Nightly batch at 01:30**, after the 01:00 export, with the file polled for until 02:30. This is the slowest mode that meets the target: descriptions and return rules change over days, and nobody needs them streamed. It is **incremental by content hash** (only changed rows touch the index) with **deletions found by ID comparison**. A manual re-run is always safe because the job is idempotent. A replay or backfill means re-running a stored raw file. |
| **SLA / freshness target** | A catalogue change made before 01:00 is searchable in the index **by 03:00 the same day**. The index is **never more than 24 h behind** the source. **Alert at 26 h** since the last successful run. (Price and stock have their own, much tighter freshness through the live services.) |
| **Failure policy** | **Retried (temporary):** file not there yet, storage or network timeout, index write failure. Up to 5 tries with backoff (1, 2, 4, 8, 16 min).<br>**Stops the run (permanent or file-level):** a missing or renamed column (schema drift), an unreadable, empty or undecodable file, a corrupt index, or the mass-deletion guard (too many SKUs would disappear, which looks like a truncated export). Nothing is processed and the index is not touched, so the assistant keeps serving the **last good index**. Not retried, because the same file would fail again. Page the pipeline on-call and tell Merchandising.<br>**Put aside with a reason (row-level):** empty sku/name/description, unknown category, bad `returnable`, return window outside 0 to 30 (or not 0 when not returnable), and conflicting duplicate rows. These are `rejected` and go to the dead-letter table. The **index keeps the last good version** of that SKU. The other rows carry on.<br>**Skipped quietly:** identical duplicate rows (`duplicate`) and rows with no real change (`unchanged`). |
| **Observability** | **Dashboard, per run:** run id and file name, status (success/failed) and error, **last successful sync**, **freshness lag** (now minus last success, and file export time), rows read, counts of `new / changed / unchanged / duplicate / rejected / deleted`, **rejected % and top rejection reasons**, deletions vs index size, number of products in the index, embed calls made, run duration, and index version.<br>**Alerts:**<br>• Run **failed** (schema drift, unreadable file) → **page AI-platform on-call**, plus email the Merchandising owner.<br>• **No successful run in 26 h** → page on-call and Merchandising lead.<br>• **Quiet failures:** 0 rows processed, row count drops more than 20% vs yesterday, or deletions above 20% of the index → page on-call and hold the run (the guard).<br>• **Any rejected row** → daily digest to the Merchandising owner (SKU, row, reason). **Rejected above 5%** of rows → warning to Merchandising and on-call.<br>• **Changed above 30%** of products in one night → warning (a re-save storm, or a bug).<br>• A retry that succeeded → logged only, no alert. |

---

## 2. The 7 Dec results, worked out by hand

**Starting point: the index after 6 Dec.** 10 products were loaded (HP-4710 (10 days), SH-4521, KT-4588, EB-1001, BL-2203, LP-3300, BP-5100 (15 days), SL-0907, CR-6100, SP-8000). TW-0001 was rejected on 6 Dec because its category "Bath" is not in the list, so it is not in the index.

Rules I applied: trim every value, then validate. Compare only the five stored fields. Group duplicate SKUs before judging any row.

| Row | SKU | Expected status | Why |
|---|---|---|---|
| 2 | HP-4710 | **changed** | Return window 10 → 7 is a stored field. (Stock 42→40 and `updated_at` are ignored.) |
| 3 | SH-4521 | **unchanged** | Only `updated_at` changed (a re-save). All five stored fields are identical. |
| 4 | KT-4588 | **unchanged** | Price 1299 → 1199 and stock 25 → 19 are not stored fields. The assistant reads them live. |
| 5 | EB-1001 | **unchanged** | `"No "` trims to `No`, which is `no` (any case is fine) → `false`. Window 0 is correct for non-returnable. Same as the index (stock changed only). Looks changed, isn't. |
| 6 | BL-2203 | **changed** | The description now ends with "and a 2-year warranty". |
| 7 | BP-5100 | **rejected** | Return window 45 is outside 0 to 30. The index keeps 15. The SKU is still in the file, so it is **not** deleted. |
| 8 | SL-0907 | **unchanged** | Stock went to 0 (sold out), but stock is not stored. |
| 9 | CR-6100 | **unchanged** | First copy of two identical rows. Handled as normal, and it matches the index. |
| 10 | CR-6100 | **duplicate** | Identical to row 9 in every column, so a repeat. |
| 11 | SP-8000 | **rejected** | The two SP-8000 copies differ (description, price), so **every** copy is rejected as conflicting rows. Looks fine, isn't. |
| 12 | SP-8000 | **rejected** | Same: conflicting rows. The index keeps the "12-hour battery" entry. |
| 13 | TW-0001 | **new** | Category is now `Home`, which is valid. It was never loaded (rejected on 6 Dec), so it is new. |
| 14 | MT-7700 | **rejected** | Category "Fitness" is not one of the five. |
| 15 | KN-2400 | **rejected** | Description is empty. |
| 16 | AF-9100 | **new** | Valid, and not in the index yet. |

**Deleted:** `LP-3300` (Table lamp). It is in the index but absent from the 7 Dec file. BP-5100 and SP-8000 are not deleted. They appear in the file, even though their rows were rejected.

**Expected counts:** new 2, changed 2, unchanged 5, duplicate 1, rejected 5, deleted 1. That is 15 rows (2+2+5+1+5). The index ends with 11 products.

**Comparison with the code's output: identical, no differences.** A second 7 Dec run gives all 9 valid-and-matching rows `unchanged`, the same 1 duplicate and 5 rejected, and no `new`, `changed` or `deleted`.

---

## 3. `ingest.py`

See `ingest.py` in this folder (standard library only). Design notes:

- **Read, decide, write last.** Everything is computed in memory. The index file is written only at the very end, by writing a temp file and `os.replace`, so a failed or crashed run leaves the old index byte-for-byte intact. A failed run never even creates the file.
- **Header check first.** Any missing column fails the run (`"missing column: description"`) with zero rows processed. Columns are found by name, so reordered or extra columns work. A UTF-8 BOM is tolerated.
- **Duplicates are decided before validation.** Rows are grouped by SKU. If the copies differ in any column (even only price), they are all `rejected`. If they are identical, the first is processed normally and the rest are `duplicate`.
- **Change detection is by content hash** of the five stored fields. The existing entry's hash is recomputed from its fields, not trusted, so the index is robust if edited by hand.
- **Deletions are found by ID comparison:** any SKU in the index that appears nowhere in the file (rejected rows still count as present).
- **Line numbers are real file lines.** The header is line 1, and blank lines are skipped but still counted.
- **Extra safety (optional, off by default):** `ingest(csv, index, max_delete_fraction=0.25)` fails the run if more than that share of the index would be deleted. It is my answer to question 5.
- **Choices where the brief is silent:** SKUs are compared exactly after trimming (case-sensitive). Rows with an empty SKU are `rejected` and never grouped as duplicates. A row with missing trailing values has them treated as empty. A row with extra non-empty values is rejected. A non-numeric price or stock is ignored, as rule 5 says.
- Windows are matched by `[0-9]+`, so `10.5`, `1e1`, `1_0`, `-1` and the empty string are all rejected. `010` is accepted as 10.

**Tests:** `python -m unittest -v test_ingest` runs 26 tests: the given files, re-run safety, fail-safety, every validation rule and boundary (0, 30, 31, 10.5, …), each stored field triggering `changed`, price/stock/timestamp-only changes, duplicates and conflicts, reordered columns, BOM/CRLF, quoted commas, blank-line numbering, a corrupt index and the deletion guard. All pass.

---

## 4. Output of `python3 ingest.py` (all four runs)

Summary (the complete JSON is in the appendix and in `run_output.txt`):

| Run | File | Status | new | changed | unchanged | duplicate | rejected | deleted |
|---|---|---|---|---|---|---|---|---|
| 1 | 2026-12-06 | success | 10 | 0 | 0 | 0 | 1 (TW-0001, unknown category) | 0 |
| 2 | 2026-12-07 | success | 2 | 2 | 5 | 1 | 5 | 1 (LP-3300) |
| 3 | 2026-12-07 (again) | success | 0 | 0 | 9 | 1 | 5 | 0 |
| 4 | 2026-12-08 | **failed**: `missing column: description` | 0 | 0 | 0 | 0 | 0 | 0 |

The self-check passes (6 Dec: 10 `new`, 1 `rejected`). Run 3 shows the function is safe to run twice. Run 4 shows it fails safely: the column was renamed to `product_description`, no rows were processed, and the index file was untouched (the 11 products from run 2 are still in it).

---

## 5. Answers to the six questions

**1. Price and stock.** The product index holds only what the assistant *searches by meaning*: name, category, description and return rules. A price drop or a sell-out changes none of those, so there is nothing in the index to update. `unchanged` is the correct answer. Putting price or stock into the index would also be harmful. The index is rebuilt overnight, so by 10 am it could quote yesterday's price or say "in stock" when the item sold out. It would also force a pointless re-embed every time a number moves. The assistant gets today's price and stock **live, at question time**, by calling the pricing service and the stock service (tool calls, as with `get_order()`). The numbers are exact right now.

**2. Timestamps vs hashes.** A pipeline that trusts `updated_at` would see SH-4521's new timestamp, call it changed, and re-chunk, re-embed and re-write a product whose content is identical. The timestamp only says "someone saved it", not "something meaningful changed". With 50,000 products all re-saved nightly, that is **50,000 re-embeds every night** for no new information. It costs embedding money, makes the run slow (it risks missing the 03:00 target), churns the index and the old-chunk deletes, and gives more chances to fail. With a content hash the same night is about 50,000 cheap hash comparisons and only the few real edits are embedded. Timestamps also can't see deletions, and they can lie (clock skew, a bulk tool that doesn't bump them).

**3. A rejected update.** The index still says 15 days, so the assistant answers "you can return the backpack within **15 days**". This is acceptable as a temporary state: 15 is the last value Merchandising approved, and the pipeline never published an invalid value. It is much better than guessing a value the validation rejected. It is not perfect. If 45 days was a real, intentional extension, customers are told less than they are entitled to. If 45 was a typo, the assistant is correct.
**Alert:** a *data-quality* alert, severity warning (not a page, since the pipeline worked as designed). It goes to the **Merchandising owner** (SKU BP-5100, row 7, "return_window_days 45 outside 0 to 30, index kept at 15"), with the pipeline team copied through the daily digest.
**Next:** Merchandising checks the intended value. If it is a typo, they fix the source and the next nightly run (or a manual re-run, which is safe) updates the index. If 45 days is genuinely allowed, the business owner approves changing the rule (the 0 to 30 limit is a validation setting), and then the row is replayed. The rejected row stays in the dead-letter table until resolved, and if it is still unresolved after N days the alert escalates.

**4. Conflicting rows.** Two SP-8000 rows say different things (12-hour vs 20-hour battery, price 2799 vs 2999). Keeping the *first* or the *last* is a coin toss based on file order, which has no meaning. A wrong pick publishes a confidently wrong spec to every customer. The newer `updated_at` on row 12 looks like the winner, but the pipeline can't be sure: a clock may be off, or a stale row may have been re-saved. Rejecting both keeps the last known good entry, makes the problem visible, and costs only a delay. To pick safely, the source would have to send **one row per SKU** (a unique-key constraint in the export), or a reliable **version or revision number**, or an explicit `is_current`/`effective_from` flag, with a documented rule such as "highest version wins".

**5. A broken file.** With the right columns but only 3 rows, my function (as the brief defines it) sees 3 SKUs. The other **8 of 11** indexed products are not in the file, so they are `deleted` and removed from the index. The assistant would suddenly know nothing about the kettle, mixer grinder and so on. It would say "I don't have information on that" or, worse, guess. That's a quiet failure: the run reports `success`.
**Guards I would add:** (a) a **mass-deletion / row-count guard**: fail the run and alert if the file has far fewer rows than the last good load, or if deletions would exceed about 20% of the index. (My function has this as the optional `max_delete_fraction` argument, which fails the run and leaves the index untouched. I recommend turning it on in production, e.g. 0.2.) (b) A **completeness check from the source**: a manifest or trailer row with the expected row count and a checksum, which we verify before running. (c) **Soft-delete**: mark products as retired and only purge them after a few days, so a bad night is recoverable. (d) A human approval step for large deletions.

**6. Which return window applies?** No. The index only holds the *current* value (7 days). A customer who bought on 2 Dec was sold the product under the 10-day rule, and the assistant would wrongly say 7. Whether the old or new rule applies depends on the purchase date, and the index can't tell.
**What I'd change:** (a) Keep **history** instead of overwriting: when a row is `changed`, also append the old and new values to a catalogue-history table (valid-from/valid-to dates, e.g. the `updated_at` of the change, with the run id as lineage). The index can still hold only the current five fields, which keeps the brief's contract. (b) Better, work out the answer **per order, in the pipeline, not in the model**: when the order is placed or delivered, the order service stores the return window that applied and a ready-made `return_by` date. The live `get_order()` lookup then returns "return by 12 Dec" for that customer, and the assistant just reads it, the same pattern as `expected_by` in the class example. The model never calculates, and the answer is right for every order whichever policy version was in force.

---

## Appendix: full output of `python3 ingest.py`

```json
{
  "file": "catalogue_2026-12-06.csv",
  "status": "success",
  "error": null,
  "rows": [
    {
      "row": 2,
      "sku": "HP-4710",
      "status": "new",
      "reason": ""
    },
    {
      "row": 3,
      "sku": "SH-4521",
      "status": "new",
      "reason": ""
    },
    {
      "row": 4,
      "sku": "KT-4588",
      "status": "new",
      "reason": ""
    },
    {
      "row": 5,
      "sku": "EB-1001",
      "status": "new",
      "reason": ""
    },
    {
      "row": 6,
      "sku": "BL-2203",
      "status": "new",
      "reason": ""
    },
    {
      "row": 7,
      "sku": "LP-3300",
      "status": "new",
      "reason": ""
    },
    {
      "row": 8,
      "sku": "BP-5100",
      "status": "new",
      "reason": ""
    },
    {
      "row": 9,
      "sku": "SL-0907",
      "status": "new",
      "reason": ""
    },
    {
      "row": 10,
      "sku": "CR-6100",
      "status": "new",
      "reason": ""
    },
    {
      "row": 11,
      "sku": "SP-8000",
      "status": "new",
      "reason": ""
    },
    {
      "row": 12,
      "sku": "TW-0001",
      "status": "rejected",
      "reason": "unknown category: 'Bath'"
    }
  ],
  "deleted": [],
  "counts": {
    "new": 10,
    "changed": 0,
    "unchanged": 0,
    "duplicate": 0,
    "rejected": 1,
    "deleted": 0
  }
}
{
  "file": "catalogue_2026-12-07.csv",
  "status": "success",
  "error": null,
  "rows": [
    {
      "row": 2,
      "sku": "HP-4710",
      "status": "changed",
      "reason": ""
    },
    {
      "row": 3,
      "sku": "SH-4521",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 4,
      "sku": "KT-4588",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 5,
      "sku": "EB-1001",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 6,
      "sku": "BL-2203",
      "status": "changed",
      "reason": ""
    },
    {
      "row": 7,
      "sku": "BP-5100",
      "status": "rejected",
      "reason": "return_window_days must be a whole number from 0 to 30, got '45'"
    },
    {
      "row": 8,
      "sku": "SL-0907",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 9,
      "sku": "CR-6100",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 10,
      "sku": "CR-6100",
      "status": "duplicate",
      "reason": "identical copy of row 9"
    },
    {
      "row": 11,
      "sku": "SP-8000",
      "status": "rejected",
      "reason": "conflicting rows for SP-8000 (rows 11, 12)"
    },
    {
      "row": 12,
      "sku": "SP-8000",
      "status": "rejected",
      "reason": "conflicting rows for SP-8000 (rows 11, 12)"
    },
    {
      "row": 13,
      "sku": "TW-0001",
      "status": "new",
      "reason": ""
    },
    {
      "row": 14,
      "sku": "MT-7700",
      "status": "rejected",
      "reason": "unknown category: 'Fitness'"
    },
    {
      "row": 15,
      "sku": "KN-2400",
      "status": "rejected",
      "reason": "description is empty"
    },
    {
      "row": 16,
      "sku": "AF-9100",
      "status": "new",
      "reason": ""
    }
  ],
  "deleted": [
    "LP-3300"
  ],
  "counts": {
    "new": 2,
    "changed": 2,
    "unchanged": 5,
    "duplicate": 1,
    "rejected": 5,
    "deleted": 1
  }
}
{
  "file": "catalogue_2026-12-07.csv",
  "status": "success",
  "error": null,
  "rows": [
    {
      "row": 2,
      "sku": "HP-4710",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 3,
      "sku": "SH-4521",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 4,
      "sku": "KT-4588",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 5,
      "sku": "EB-1001",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 6,
      "sku": "BL-2203",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 7,
      "sku": "BP-5100",
      "status": "rejected",
      "reason": "return_window_days must be a whole number from 0 to 30, got '45'"
    },
    {
      "row": 8,
      "sku": "SL-0907",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 9,
      "sku": "CR-6100",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 10,
      "sku": "CR-6100",
      "status": "duplicate",
      "reason": "identical copy of row 9"
    },
    {
      "row": 11,
      "sku": "SP-8000",
      "status": "rejected",
      "reason": "conflicting rows for SP-8000 (rows 11, 12)"
    },
    {
      "row": 12,
      "sku": "SP-8000",
      "status": "rejected",
      "reason": "conflicting rows for SP-8000 (rows 11, 12)"
    },
    {
      "row": 13,
      "sku": "TW-0001",
      "status": "unchanged",
      "reason": ""
    },
    {
      "row": 14,
      "sku": "MT-7700",
      "status": "rejected",
      "reason": "unknown category: 'Fitness'"
    },
    {
      "row": 15,
      "sku": "KN-2400",
      "status": "rejected",
      "reason": "description is empty"
    },
    {
      "row": 16,
      "sku": "AF-9100",
      "status": "unchanged",
      "reason": ""
    }
  ],
  "deleted": [],
  "counts": {
    "new": 0,
    "changed": 0,
    "unchanged": 9,
    "duplicate": 1,
    "rejected": 5,
    "deleted": 0
  }
}
{
  "file": "catalogue_2026-12-08.csv",
  "status": "failed",
  "error": "missing column: description",
  "rows": [],
  "deleted": [],
  "counts": {
    "new": 0,
    "changed": 0,
    "unchanged": 0,
    "duplicate": 0,
    "rejected": 0,
    "deleted": 0
  }
}
```
