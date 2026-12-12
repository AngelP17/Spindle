"""Fetch a Backblaze quarterly archive and extract only selected daily members."""

import argparse
import json
import shutil
from datetime import date
from pathlib import Path, PurePosixPath
from urllib.request import urlopen
from zipfile import ZipFile

from spindle.bronze import DAILY_FILE, sha256_of

BASE = "https://f001.backblazeb2.com/file/Backblaze-Hard-Drive-Data"


def extract(archive, landing, start=None, end=None):
    landing.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive) as z:
        members = {}
        for member in z.infolist():
            p = PurePosixPath(member.filename)
            if (
                member.is_dir()
                or "__MACOSX" in p.parts
                or not DAILY_FILE.fullmatch(p.name)
            ):
                continue
            day = date.fromisoformat(p.stem)
            if (start and day < start) or (end and day > end):
                continue
            if p.name in members:
                raise ValueError(f"Duplicate daily members: {p.name}")
            members[p.name] = member
        if not members:
            raise ValueError("No daily CSVs in the selected archive range")
        for name, member in sorted(members.items()):
            target = landing / name
            partial = target.with_suffix(".part")
            try:
                with z.open(member) as src, partial.open("wb") as out:
                    shutil.copyfileobj(src, out, 1024 * 1024)
                partial.replace(target)
            finally:
                partial.unlink(missing_ok=True)
    return sorted(members)


def fetch(
    quarter, root, start=None, end=None, expected_sha256=None, archive_only=False
):
    import re

    if not re.fullmatch(r"\d{4}Q[1-4]", quarter):
        raise ValueError("Use YYYYQn, for example 2026Q1")
    if start and end and start > end:
        raise ValueError("Start date must precede end date")
    year, q = quarter.split("Q")
    url = f"{BASE}/data_Q{q}_{year}.zip"
    archive = root / "archives" / f"{quarter}.zip"
    archive.parent.mkdir(parents=True, exist_ok=True)
    partial = archive.with_suffix(".part")
    if not archive.exists():
        try:
            with urlopen(url, timeout=60) as src, partial.open("wb") as out:
                shutil.copyfileobj(src, out, 1024 * 1024)
            if (
                expected_sha256
                and sha256_of(partial).lower() != expected_sha256.lower()
            ):
                raise ValueError("Archive SHA-256 mismatch")
            with ZipFile(partial):
                pass
            partial.replace(archive)
        finally:
            partial.unlink(missing_ok=True)
    digest = sha256_of(archive)
    if expected_sha256 and digest.lower() != expected_sha256.lower():
        raise ValueError("Archive SHA-256 mismatch")
    result = {
        "url": url,
        "sha256": digest,
        "bytes": archive.stat().st_size,
        "files": [],
    }
    if archive_only:
        return result
    out = root / "landing" / quarter
    result["files"] = extract(archive, out, start, end)
    (out / "source.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8"
    )
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("quarter")
    p.add_argument("--root", type=Path, default=Path("data"))
    p.add_argument("--from", dest="start", type=date.fromisoformat)
    p.add_argument("--to", dest="end", type=date.fromisoformat)
    p.add_argument("--sha256")
    p.add_argument("--archive-only", action="store_true")
    args = p.parse_args()
    print(
        json.dumps(
            fetch(
                args.quarter,
                args.root,
                args.start,
                args.end,
                args.sha256,
                args.archive_only,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
