#!/usr/bin/env python3
import argparse
import collections
import json
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
BASELINE = ROOT / "scripts" / "lint_baseline.json"
MAXIMUM_LINES = 1500

SLASH_COMMENT = re.compile(r"^\s*(?://|/\*)")
RULES = {
    ".css": (("truncation", re.compile(r"text-overflow\s*:\s*ellipsis|line-clamp\s*:")),),
    ".js": (("comment", SLASH_COMMENT),),
    ".mjs": (("comment", SLASH_COMMENT),),
    ".py": (("comment", re.compile(r"^\s*#(?!!)")),),
    ".rs": (("comment", SLASH_COMMENT),),
}
GENERATED = (
    "packages/netaudio-core/include/",
    "packages/netaudio/src/netaudio/daemon/http/webapp/vendor/",
)


def tracked_files():
    output = subprocess.run(
        ["git", "ls-files", "-z", "packages", "scripts", "tests"],
        capture_output=True,
        check=True,
        cwd=ROOT,
    ).stdout.decode("utf-8")
    for relative in sorted(path for path in output.split("\0") if path):
        if relative.startswith(GENERATED):
            continue
        if pathlib.PurePosixPath(relative).suffix in RULES:
            yield relative


def findings():
    for relative in tracked_files():
        path = ROOT / relative
        if not path.is_file():
            continue
        lines = path.read_text(encoding="utf-8", errors="replace").split("\n")
        if len(lines) > MAXIMUM_LINES:
            yield "file-length", relative, 0, "over the limit"
        for number, line in enumerate(lines, start=1):
            for rule, pattern in RULES[path.suffix]:
                if pattern.search(line):
                    yield rule, relative, number, line.strip()


def key(rule, path, text):
    return f"{rule} | {path} | {text}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--update-baseline", action="store_true")
    arguments = parser.parse_args()

    found = list(findings())
    counts = collections.Counter(key(rule, path, text) for rule, path, _, text in found)
    if arguments.update_baseline:
        BASELINE.write_text(json.dumps(dict(sorted(counts.items())), indent=2) + "\n", encoding="utf-8")
        print(f"Recorded {sum(counts.values())} accepted findings.")
        return 0

    accepted = json.loads(BASELINE.read_text(encoding="utf-8")) if BASELINE.exists() else {}
    remaining = dict(accepted)
    new = []
    for rule, path, number, text in found:
        entry = key(rule, path, text)
        if remaining.get(entry, 0) > 0:
            remaining[entry] -= 1
        else:
            new.append(f"  {path}:{number}: {rule}: {text}")
    stale = sorted(entry for entry, count in remaining.items() if count > 0)
    if new:
        print("New rule violations:", file=sys.stderr)
        for line in new:
            print(line, file=sys.stderr)
    if stale:
        print("Accepted findings that no longer exist; run scripts/lint_rules.py --update-baseline:", file=sys.stderr)
        for entry in stale:
            print(f"  {entry}", file=sys.stderr)
    return 1 if new or stale else 0


if __name__ == "__main__":
    sys.exit(main())
