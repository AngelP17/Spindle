"""Render an SVG from the independently generated Q1 comparison JSON."""

import argparse
import json
from html import escape
from pathlib import Path


def render(result):
    if result.get("mode") != "independent_zip_audit_not_spark":
        raise ValueError("Expected the independent archive-audit format")
    outcomes = result["outcomes"]
    matches = outcomes.get("match", 0)
    total = sum(outcomes.values())
    details = sorted(
        (row for row in result["models"] if row["afr_pct"] is not None),
        key=lambda row: row["afr_pct"],
        reverse=True,
    )[:5]
    maximum = max((r["afr_pct"] for r in details), default=1) or 1
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 395" role="img" aria-labelledby="label">',
        '<title id="label">Backblaze Q1 2026 archive audit: top five observed failure rates</title>',
        '<rect width="800" height="395" fill="#101c29" rx="18"/>',
        '<g font-family="system-ui, sans-serif" fill="#e9f5ff">',
        '<text x="32" y="48" font-size="28" font-weight="700">Spindle | Q1 2026 archive audit</text>',
        f'<text x="32" y="79" font-size="16">{result["rows"]:,} rows · {result["days"]} days · '
        f"{matches}/{total} published AFR rows matched</text>",
        '<text x="32" y="112" fill="#8edbd4" font-size="14">Top five observed AFRs, published model set</text>',
    ]
    for i, row in enumerate(details):
        y = 146 + 44 * i
        p = row["afr_pct"]
        name = escape(row["model"])
        w = 412 * p / maximum
        parts.extend(
            [
                f'<text x="32" y="{y + 18}" font-size="14">{name}</text>',
                f'<rect x="240" y="{y}" width="{w:.2f}" height="24" fill="#52c8b9" rx="4"/>',
                f'<text x="705" y="{y + 18}" font-size="15">{p:.2f}%</text>',
            ]
        )
    parts.append(
        '<text x="32" y="374" fill="#adc1cf" font-size="13">'
        "Data: Backblaze Drive Stats. Independent ZIP audit; not Spark runtime evidence.</text>"
    )
    return "\n".join([*parts, "</g>", "</svg>", ""])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("input", type=Path)
    p.add_argument("output", type=Path)
    a = p.parse_args()
    a.output.write_text(render(json.loads(a.input.read_text())), encoding="utf-8")


if __name__ == "__main__":
    main()
