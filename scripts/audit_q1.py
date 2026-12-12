"""Independently count Q1 publisher models directly from the ZIP, without Spark."""

import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]


def audit(archive, reference):
    with reference.open(encoding="utf-8") as stream:
        refs = list(csv.DictReader(stream))
    start = date(2026, 1, 1)
    expected = {(start + timedelta(days=i)).isoformat() for i in range(90)}
    models = {r["model"].encode() for r in refs}
    rows = 0
    serials = defaultdict(set)
    aliases = re.compile(rb"^(?:HGST|TOSHIBA|WDC) ([A-Z0-9]+)$")
    names = {}
    days, failures, last = Counter(), Counter(), Counter()
    with ZipFile(archive) as z:
        members = {}
        for name in z.namelist():
            path = PurePosixPath(name)
            day = path.stem
            if (
                path.suffix == ".csv"
                and day in expected
                and "__MACOSX" not in path.parts
            ):
                if day in members:
                    raise ValueError(f"Duplicate daily member: {day}")
                members[day] = name
        if set(members) != expected:
            raise ValueError("Missing daily members")
        for day, name in sorted(members.items()):
            day_bytes = day.encode()
            keys = {}
            candidates = {}
            with z.open(name) as f:
                if f.readline().split(b",", 5)[:5] != [
                    b"date",
                    b"serial_number",
                    b"model",
                    b"capacity_bytes",
                    b"failure",
                ]:
                    raise ValueError(f"Unexpected column order: {name}")
                for line in f:
                    rows += 1
                    if b'"' in line[:200]:
                        fields = [
                            s.encode() for s in next(csv.reader([line.decode()]))[:5]
                        ]
                    else:
                        fields = line.split(b",", 5)[:5]
                    if len(fields) != 5:
                        continue
                    observed, serial, model, capacity, failure = fields
                    serial, model = serial.strip(), model.strip()
                    if model not in names:
                        match = aliases.fullmatch(model)
                        names[model] = match[1] if match else model
                    model = names[model]
                    if serial:
                        keys[serial] = keys.get(serial, 0) + 1
                    if (
                        model not in models
                        or observed != day_bytes
                        or not serial
                        or failure not in (b"0", b"1")
                    ):
                        continue
                    try:
                        if int(capacity) <= 0:
                            continue
                    except ValueError:
                        continue
                    candidates[serial] = (model, failure == b"1")
            for serial, (model, failed) in candidates.items():
                if keys[serial] != 1:
                    continue
                days[model] += 1
                serials[model].add(serial)
                failures[model] += failed
                if day == "2026-03-31":
                    last[model] += 1
    output = []
    for r in refs:
        m = r["model"].encode()
        afr = 36500 * failures[m] / days[m] if days[m] else None
        exact = all(
            (
                days[m] == int(r["published_drive_days"]),
                failures[m] == int(r["published_failures"]),
                len(serials[m]) == int(r["published_drive_count"]),
            )
        )
        outcome = (
            "missing_model"
            if afr is None
            else "match"
            if exact and abs(afr - float(r["published_afr_pct"])) <= 0.005000001
            else "difference"
        )
        output.append(
            {
                "model": r["model"],
                "drive_days": days[m],
                "failures": failures[m],
                "quarter_end_count": last[m],
                "quarter_drive_count": len(serials[m]),
                "afr_pct": afr,
                "outcome": outcome,
                "drive_days_delta": days[m] - int(r["published_drive_days"]),
                "failures_delta": failures[m] - int(r["published_failures"]),
                "end_count_delta": last[m] - int(r["published_drive_count"]),
                "unique_count_delta": len(serials[m]) - int(r["published_drive_count"]),
            }
        )
    return {
        "mode": "independent_zip_audit_not_spark",
        "days": len(members),
        "rows": rows,
        "outcomes": dict(Counter(r["outcome"] for r in output)),
        "models": output,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive", type=Path)
    p.add_argument(
        "--reference",
        type=Path,
        default=ROOT / "src/spindle/reference/backblaze_2026q1.csv",
    )
    a = p.parse_args()
    print(json.dumps(audit(a.archive, a.reference), indent=2))


if __name__ == "__main__":
    main()
