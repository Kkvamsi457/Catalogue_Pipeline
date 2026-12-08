"""ShopCo catalogue pipeline: ingest one catalogue file into the product index."""
import csv
import hashlib
import json
import os
import re
import tempfile

CATEGORIES = ["Audio", "Bags", "Footwear", "Home", "Kitchen"]
REQUIRED_COLUMNS = ["sku", "name", "category", "description", "returnable",
                    "return_window_days", "price_inr", "stock", "updated_at"]

# The only fields that go into the product index. price_inr, stock and updated_at
# are deliberately left out: price and stock are read live by the assistant.
STORED_FIELDS = ["name", "category", "description", "returnable", "return_window_days"]
STATUSES = ["new", "changed", "unchanged", "duplicate", "rejected", "deleted"]

_WHOLE_NUMBER = re.compile(r"[0-9]+")


def _empty_counts() -> dict:
    return {status: 0 for status in STATUSES}


def _failed(csv_path: str, error: str) -> dict:
    return {
        "file": os.path.basename(csv_path),
        "status": "failed",
        "error": error,
        "rows": [],
        "deleted": [],
        "counts": _empty_counts(),
    }


def _entry_hash(entry: dict) -> str:
    """Hash of the five stored fields (works on a new entry or one read from the index)."""
    payload = json.dumps({field: entry.get(field) for field in STORED_FIELDS},
                         sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _read_file(csv_path: str):
    """Return (header, records). Each record has its file line number, trimmed values and extras."""
    with open(csv_path, newline="", encoding="utf-8-sig") as handle:
        reader = csv.reader(handle)
        header = next(reader, None) or []
        header = [name.strip() for name in header]
        missing = [col for col in REQUIRED_COLUMNS if col not in header]
        if missing:
            return header, missing, []

        position = {}
        for i, name in enumerate(header):
            if name and name not in position:
                position[name] = i

        records = []
        previous_line = reader.line_num
        for fields in reader:
            line = previous_line + 1
            previous_line = reader.line_num
            if len(fields) <= 1 and not (fields[0].strip() if fields else ""):
                continue  # blank line
            values = {name: (fields[i].strip() if i < len(fields) else "")
                      for name, i in position.items()}
            extra = [value.strip() for value in fields[len(header):]]
            records.append({
                "row": line,
                "sku": values["sku"],
                "values": values,
                "extra": extra,
                "signature": (tuple(sorted(values.items())), tuple(extra)),
            })
        return header, [], records


def _validate(record: dict):
    """Apply the row rules. Return (entry, "") if valid, or (None, reason) if not."""
    values = record["values"]
    problems = []

    if any(record["extra"]):
        problems.append("more values than columns")
    if not values["sku"]:
        problems.append("sku is empty")
    if not values["name"]:
        problems.append("name is empty")
    if not values["description"]:
        problems.append("description is empty")

    category = None
    for allowed in CATEGORIES:
        if values["category"].casefold() == allowed.casefold():
            category = allowed
    if category is None:
        problems.append(f"unknown category: {values['category']!r}")

    returnable = None
    flag = values["returnable"].casefold()
    if flag in ("yes", "no"):
        returnable = flag == "yes"
    else:
        problems.append(f"returnable must be yes or no, got {values['returnable']!r}")

    window = None
    raw_window = values["return_window_days"]
    if _WHOLE_NUMBER.fullmatch(raw_window) and int(raw_window) <= 30:
        window = int(raw_window)
    else:
        problems.append(f"return_window_days must be a whole number from 0 to 30, got {raw_window!r}")
    if returnable is False and window not in (None, 0):
        problems.append("return_window_days must be 0 when returnable is no")

    if problems:
        return None, "; ".join(problems)

    entry = {
        "name": values["name"],
        "category": category,
        "description": values["description"],
        "returnable": returnable,
        "return_window_days": window,
    }
    entry["hash"] = _entry_hash(entry)
    return entry, ""


def _write_index_atomically(index_path: str, index: dict) -> None:
    directory = os.path.dirname(os.path.abspath(index_path))
    os.makedirs(directory, exist_ok=True)
    handle = tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=directory,
                                         suffix=".tmp", delete=False)
    try:
        with handle:
            json.dump(index, handle, indent=2, ensure_ascii=False)
        os.replace(handle.name, index_path)
    except BaseException:
        if os.path.exists(handle.name):
            os.remove(handle.name)
        raise


def ingest(csv_path: str, index_path: str, max_delete_fraction: float = None) -> dict:
    """Ingest one catalogue file into the product index at index_path. Return the run report.

    max_delete_fraction is an optional safety guard (off by default): if more than that
    share of the indexed products would be deleted, the run fails and the index is untouched.
    """
    # 1. Load the existing index (nothing is written until the very end).
    index = {}
    if os.path.exists(index_path):
        try:
            with open(index_path, encoding="utf-8") as handle:
                index = json.load(handle)
        except (OSError, ValueError) as exc:
            return _failed(csv_path, f"cannot read index: {exc}")
        if not isinstance(index, dict):
            return _failed(csv_path, "cannot read index: not a JSON object")

    # 2. Read the file. A bad header fails the whole run.
    try:
        _, missing, records = _read_file(csv_path)
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        return _failed(csv_path, f"cannot read file: {exc}")
    if missing:
        return _failed(csv_path, "missing column: " + ", ".join(missing))

    # 3. Group rows by SKU so duplicates and conflicts can be seen up front.
    groups = {}
    for record in records:
        if record["sku"]:
            groups.setdefault(record["sku"], []).append(record)

    # 4. Decide a status for every row.
    new_index = dict(index)
    rows = []
    counts = _empty_counts()

    def add(record, status, reason=""):
        counts[status] += 1
        rows.append({"row": record["row"], "sku": record["sku"], "status": status, "reason": reason})

    for record in records:
        group = groups.get(record["sku"], [])
        if len(group) > 1:
            if len({copy["signature"] for copy in group}) > 1:
                numbers = ", ".join(str(copy["row"]) for copy in group)
                add(record, "rejected", f"conflicting rows for {record['sku']} (rows {numbers})")
                continue
            if record is not group[0]:
                add(record, "duplicate", f"identical copy of row {group[0]['row']}")
                continue

        entry, reason = _validate(record)
        if entry is None:
            add(record, "rejected", reason)
            continue

        existing = index.get(record["sku"])
        if existing is None:
            new_index[record["sku"]] = entry
            add(record, "new")
        elif _entry_hash(existing) != entry["hash"]:
            new_index[record["sku"]] = entry
            add(record, "changed")
        else:
            add(record, "unchanged")

    # 5. Anything in the index that is not in the file at all is deleted.
    present = set(groups)
    deleted = sorted(sku for sku in index if sku not in present)
    if (max_delete_fraction is not None and index
            and len(deleted) / len(index) > max_delete_fraction):
        return _failed(csv_path, f"too many deletions: {len(deleted)} of {len(index)} "
                                 "indexed products are missing from the file")
    for sku in deleted:
        del new_index[sku]
    counts["deleted"] = len(deleted)

    # 6. Save the index in one atomic step.
    try:
        _write_index_atomically(index_path, new_index)
    except OSError as exc:
        return _failed(csv_path, f"cannot write index: {exc}")

    return {
        "file": os.path.basename(csv_path),
        "status": "success",
        "error": None,
        "rows": rows,
        "deleted": deleted,
        "counts": counts,
    }


if __name__ == "__main__":
    if os.path.exists("product_index.json"):
        os.remove("product_index.json")          # start from an empty index each time
    for name in ["catalogue_2026-12-06.csv", "catalogue_2026-12-07.csv",
                 "catalogue_2026-12-07.csv", "catalogue_2026-12-08.csv"]:
        report = ingest(name, "product_index.json")
        print(json.dumps(report, indent=2))
