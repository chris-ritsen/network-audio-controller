#!/usr/bin/env python3
import argparse
import collections
import json
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
BASELINE = ROOT / "scripts" / "panic_baseline.json"
LINTS = (
    "clippy::expect_used",
    "clippy::panic",
    "clippy::todo",
    "clippy::unimplemented",
    "clippy::unreachable",
    "clippy::unwrap_used",
)


def findings(offline):
    command = ["cargo", "clippy", "--locked", "--workspace", "--message-format", "json"]
    if offline:
        command.append("--offline")
    command.append("--")
    for lint in LINTS:
        command.extend(["-W", lint])
    process = subprocess.run(command, capture_output=True, text=True, cwd=ROOT)
    if process.returncode != 0:
        sys.stderr.write(process.stderr)
        raise SystemExit(process.returncode)
    seen = set()
    for line in process.stdout.split("\n"):
        if not line.startswith("{"):
            continue
        record = json.loads(line)
        message = record.get("message") or {}
        code = (message.get("code") or {}).get("code")
        if code not in LINTS:
            continue
        for span in message.get("spans", []):
            if not span.get("is_primary"):
                continue
            location = (code, span["file_name"], span["line_start"], span["column_start"])
            if location not in seen:
                seen.add(location)
                yield location


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--update-baseline", action="store_true")
    arguments = parser.parse_args()

    found = sorted(findings(arguments.offline))
    counts = collections.Counter(f"{code} | {path}" for code, path, _, _ in found)
    if arguments.update_baseline:
        BASELINE.write_text(json.dumps(dict(sorted(counts.items())), indent=2) + "\n", encoding="utf-8")
        print(f"Recorded {sum(counts.values())} accepted panic sites.")
        return 0

    accepted = json.loads(BASELINE.read_text(encoding="utf-8")) if BASELINE.exists() else {}
    grown = sorted(entry for entry, count in counts.items() if count > accepted.get(entry, 0))
    shrunk = sorted(entry for entry, count in accepted.items() if counts.get(entry, 0) < count)
    if grown:
        print("New code that can panic:", file=sys.stderr)
        for entry in grown:
            code, path = entry.split(" | ")
            print(f"  {path}: {code}: {counts[entry]} sites, {accepted.get(entry, 0)} accepted", file=sys.stderr)
            for found_code, found_path, line, column in found:
                if found_code == code and found_path == path:
                    print(f"    {path}:{line}:{column}", file=sys.stderr)
    if shrunk:
        print(
            "Accepted panic sites that no longer exist; run scripts/check_panics.py --update-baseline:", file=sys.stderr
        )
        for entry in shrunk:
            print(f"  {entry}", file=sys.stderr)
    return 1 if grown or shrunk else 0


if __name__ == "__main__":
    sys.exit(main())
