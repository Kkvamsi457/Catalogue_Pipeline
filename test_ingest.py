"""Tests for ingest.py. Run: python -m unittest -v test_ingest"""
import json
import os
import shutil
import tempfile
import unittest

from ingest import ingest

HERE = os.path.dirname(os.path.abspath(__file__))
HEADER = "sku,name,category,description,returnable,return_window_days,price_inr,stock,updated_at"
STORED = {"name", "category", "description", "returnable", "return_window_days", "hash"}


class IngestTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.index = os.path.join(self.dir, "idx.json")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def csv(self, *lines, header=HEADER, name="c.csv"):
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write("\n".join([header, *lines]) + "\n")
        return path

    def raw(self):
        with open(self.index, "rb") as f:
            return f.read()

    def load(self):
        with open(self.index, encoding="utf-8") as f:
            return json.load(f)

    def statuses(self, report):
        return [r["status"] for r in report["rows"]]

    def given(self, day):
        return os.path.join(HERE, f"catalogue_2026-12-{day}.csv")

    # ---- the given files -------------------------------------------------
    def test_given_files(self):
        r6 = ingest(self.given("06"), self.index)
        self.assertEqual(r6["counts"], {"new": 10, "changed": 0, "unchanged": 0,
                                        "duplicate": 0, "rejected": 1, "deleted": 0})
        r7 = ingest(self.given("07"), self.index)
        self.assertEqual(self.statuses(r7), [
            "changed", "unchanged", "unchanged", "unchanged", "changed", "rejected",
            "unchanged", "unchanged", "duplicate", "rejected", "rejected", "new",
            "rejected", "rejected", "new"])
        self.assertEqual(r7["deleted"], ["LP-3300"])
        self.assertEqual([r["row"] for r in r7["rows"]], list(range(2, 17)))
        idx = self.load()
        self.assertEqual(len(idx), 11)
        self.assertNotIn("LP-3300", idx)
        self.assertEqual(idx["HP-4710"]["return_window_days"], 7)
        self.assertEqual(idx["BP-5100"]["return_window_days"], 15)
        self.assertEqual(idx["SP-8000"]["description"],
                         "Portable waterproof speaker with a 12-hour battery.")
        self.assertIs(idx["EB-1001"]["returnable"], False)
        self.assertEqual(idx["TW-0001"]["category"], "Home")
        for entry in idx.values():
            self.assertEqual(set(entry), STORED)

    def test_rerun_is_idempotent(self):
        ingest(self.given("06"), self.index)
        ingest(self.given("07"), self.index)
        before = self.raw()
        again = ingest(self.given("07"), self.index)
        self.assertEqual(self.raw(), before)
        for status in ("new", "changed", "deleted"):
            self.assertEqual(again["counts"][status], 0)
        self.assertEqual(again["deleted"], [])

    def test_missing_column_fails_and_leaves_index(self):
        ingest(self.given("06"), self.index)
        before = self.raw()
        report = ingest(self.given("08"), self.index)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["error"], "missing column: description")
        self.assertEqual(report["rows"], [])
        self.assertEqual(report["deleted"], [])
        self.assertEqual(self.raw(), before)

    def test_failed_run_does_not_create_index(self):
        path = self.csv("x", header="sku,name")
        report = ingest(path, self.index)
        self.assertEqual(report["status"], "failed")
        self.assertFalse(os.path.exists(self.index))

    def test_missing_file_fails(self):
        report = ingest(os.path.join(self.dir, "nope.csv"), self.index)
        self.assertEqual(report["status"], "failed")
        self.assertFalse(os.path.exists(self.index))

    # ---- validation -------------------------------------------------------
    def test_trim_and_case_normalisation(self):
        path = self.csv("  A-1 , Mug , audio , Nice mug. , YES , 07 ,1,2,x")
        report = ingest(path, self.index)
        self.assertEqual(self.statuses(report), ["new"])
        entry = self.load()["A-1"]
        self.assertEqual((entry["name"], entry["category"], entry["description"]),
                         ("Mug", "Audio", "Nice mug."))
        self.assertIs(entry["returnable"], True)
        self.assertEqual(entry["return_window_days"], 7)

    def test_return_window_rules(self):
        cases = {
            "0": "new", "30": "new", "31": "rejected", "-1": "rejected", "10.5": "rejected",
            "abc": "rejected", "": "rejected", "1e1": "rejected", "1_0": "rejected",
        }
        for window, expected in cases.items():
            with self.subTest(window=window):
                path = self.csv(f"A-1,N,Home,D,yes,{window},1,1,x")
                report = ingest(path, os.path.join(self.dir, f"i{abs(hash(window))}.json"))
                self.assertEqual(self.statuses(report), [expected])

    def test_non_returnable_needs_zero_window(self):
        path = self.csv("A-1,N,Home,D,no,5,1,1,x", "A-2,N,Home,D,no,0,1,1,x",
                        "A-3,N,Home,D,maybe,0,1,1,x", "A-4,N,Home,D,,0,1,1,x")
        report = ingest(path, self.index)
        self.assertEqual(self.statuses(report), ["rejected", "new", "rejected", "rejected"])

    def test_empty_required_fields_and_unknown_category(self):
        path = self.csv(",N,Home,D,yes,1,1,1,x", "A-2,,Home,D,yes,1,1,1,x",
                        "A-3,N,Home,   ,yes,1,1,1,x", "A-4,N,Garden,D,yes,1,1,1,x",
                        ",N,Home,D,yes,1,1,1,x")
        report = ingest(path, self.index)
        self.assertEqual(self.statuses(report), ["rejected"] * 5)
        self.assertTrue(all(r["reason"] for r in report["rows"]))

    def test_price_stock_updated_at_unchecked_and_not_stored(self):
        path = self.csv("A-1,N,Home,D,yes,1,not-a-price,lots,never")
        report = ingest(path, self.index)
        self.assertEqual(self.statuses(report), ["new"])
        self.assertEqual(set(self.load()["A-1"]), STORED)

    # ---- changes ----------------------------------------------------------
    def test_price_stock_timestamp_changes_are_unchanged(self):
        ingest(self.csv("A-1,N,Home,D,yes,1,10,5,t1"), self.index)
        r = ingest(self.csv("A-1,N,Home,D,yes,1,99,0,t2"), self.index)
        self.assertEqual(self.statuses(r), ["unchanged"])

    def test_each_stored_field_triggers_changed(self):
        base = ["A-1", "N", "Home", "D", "yes", "5"]
        variants = [("name", 1, "N2"), ("category", 2, "Bags"), ("description", 3, "D2"),
                    ("returnable", 4, "no"), ("window", 5, "6")]
        for label, pos, value in variants:
            with self.subTest(field=label):
                idx = os.path.join(self.dir, f"{label}.json")
                ingest(self.csv(",".join(base) + ",1,1,t"), idx)
                row = list(base)
                row[pos] = value
                if label == "returnable":
                    row[5] = "0"
                r = ingest(self.csv(",".join(row) + ",1,1,t"), idx)
                self.assertEqual(self.statuses(r), ["changed"])

    def test_rejected_row_keeps_existing_entry(self):
        ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t"), self.index)
        r = ingest(self.csv("A-1,N,Home,D,yes,99,1,1,t"), self.index)
        self.assertEqual(self.statuses(r), ["rejected"])
        self.assertEqual(r["deleted"], [])
        self.assertEqual(self.load()["A-1"]["return_window_days"], 5)

    def test_deletion_includes_only_skus_absent_from_file(self):
        ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t", "A-2,N,Home,D,yes,5,1,1,t",
                        "A-3,N,Home,D,yes,5,1,1,t"), self.index)
        r = ingest(self.csv("A-2,N,Home,D,yes,5,1,1,t", "A-3,N,Home,D,yes,99,1,1,t"), self.index)
        self.assertEqual(r["deleted"], ["A-1"])
        self.assertEqual(r["counts"]["deleted"], 1)
        self.assertEqual(set(self.load()), {"A-2", "A-3"})

    # ---- duplicates -------------------------------------------------------
    def test_identical_duplicates_first_is_processed(self):
        row = "A-1,N,Home,D,yes,5,1,1,t"
        r = ingest(self.csv(row, row, " " + row), self.index)
        self.assertEqual(self.statuses(r), ["new", "duplicate", "duplicate"])
        self.assertTrue(all(x["reason"] for x in r["rows"][1:]))

    def test_conflicting_duplicates_all_rejected_even_if_only_price_differs(self):
        ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t"), self.index)
        r = ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t", "A-1,N,Home,D,yes,5,2,1,t",
                            "A-1,N,Home,D,yes,5,1,1,t"), self.index)
        self.assertEqual(self.statuses(r), ["rejected"] * 3)
        self.assertEqual(r["deleted"], [])
        self.assertIn("A-1", self.load())

    def test_duplicate_of_new_sku_is_not_new_twice(self):
        row = "A-1,N,Home,D,yes,5,1,1,t"
        r = ingest(self.csv(row, row), self.index)
        self.assertEqual(r["counts"]["new"], 1)

    # ---- file shape -------------------------------------------------------
    def test_reordered_and_extra_columns(self):
        header = "updated_at,stock,price_inr,return_window_days,returnable,description,category,name,sku,extra"
        path = self.csv("t,1,2,5,yes,D,home,N,A-1,zzz", header=header)
        r = ingest(path, self.index)
        self.assertEqual(self.statuses(r), ["new"])
        self.assertEqual(self.load()["A-1"]["category"], "Home")

    def test_bom_and_crlf(self):
        path = os.path.join(self.dir, "bom.csv")
        with open(path, "w", encoding="utf-8-sig", newline="") as f:
            f.write(HEADER + "\r\nA-1,N,Home,D,yes,5,1,1,t\r\n")
        self.assertEqual(self.statuses(ingest(path, self.index)), ["new"])

    def test_quoted_commas_and_line_numbers_with_blank_lines(self):
        path = self.csv('A-1,"Mug, big",Home,"Hot, cold",yes,5,1,1,t', "",
                        "A-2,N,Home,D,yes,5,1,1,t")
        r = ingest(path, self.index)
        self.assertEqual([x["row"] for x in r["rows"]], [2, 4])
        self.assertEqual(self.load()["A-1"]["name"], "Mug, big")

    def test_short_and_long_rows(self):
        path = self.csv("A-1,N,Home,D,yes,5", "A-2,N,Home,D,yes,5,1,1,t,oops", "A-3,N,Home")
        r = ingest(path, self.index)
        self.assertEqual(self.statuses(r), ["new", "rejected", "rejected"])

    def test_empty_file_fails(self):
        path = os.path.join(self.dir, "empty.csv")
        open(path, "w").close()
        self.assertEqual(ingest(path, self.index)["status"], "failed")

    def test_header_only_file_deletes_everything(self):
        ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t"), self.index)
        r = ingest(self.csv(), self.index)
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["deleted"], ["A-1"])
        self.assertEqual(self.load(), {})

    def test_corrupt_index_fails_untouched(self):
        with open(self.index, "w") as f:
            f.write("{not json")
        r = ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t"), self.index)
        self.assertEqual(r["status"], "failed")
        self.assertEqual(self.raw().decode(), "{not json")

    def test_report_shape(self):
        r = ingest(self.csv("A-1,N,Home,D,yes,5,1,1,t"), self.index)
        self.assertEqual(set(r), {"file", "status", "error", "rows", "deleted", "counts"})
        self.assertEqual(r["file"], "c.csv")
        self.assertEqual(set(r["rows"][0]), {"row", "sku", "status", "reason"})
        self.assertEqual(set(r["counts"]),
                         {"new", "changed", "unchanged", "duplicate", "rejected", "deleted"})

    # ---- optional mass-deletion guard (the answer to Q5) -------------------
    def test_mass_deletion_guard(self):
        ingest(self.given("06"), self.index)
        before = self.raw()
        truncated = self.csv(
            "HP-4710,Bluetooth headphones,Audio,Over-ear wireless headphones with a 30-hour battery and USB-C charging.,yes,7,1,1,t")
        guarded = ingest(truncated, self.index, max_delete_fraction=0.25)
        self.assertEqual(guarded["status"], "failed")
        self.assertIn("too many deletions", guarded["error"])
        self.assertEqual(self.raw(), before)
        unguarded = ingest(truncated, self.index)
        self.assertEqual(unguarded["counts"]["deleted"], 9)


if __name__ == "__main__":
    unittest.main()
