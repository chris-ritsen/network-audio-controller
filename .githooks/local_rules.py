import os
import re
import subprocess

DEFAULT_RULES_FILE = "~/.config/netaudio/commit-rules"
KINDS = ("content", "path")


def rules_file():
    configured = subprocess.run(
        ["git", "config", "--get", "hooks.localRulesFile"],
        capture_output=True,
        text=True,
    ).stdout.strip()
    return os.path.expanduser(configured or DEFAULT_RULES_FILE)


def load():
    rules = {kind: [] for kind in KINDS}
    path = rules_file()
    if not os.path.exists(path):
        return rules
    with open(path, encoding="utf-8") as rules_source:
        for number, line in enumerate(rules_source, start=1):
            line = line.strip()
            if not line:
                continue
            kind, _, pattern = line.partition(" ")
            if kind not in rules or not pattern:
                raise SystemExit(f"{path}:{number}: expected 'content PATTERN' or 'path PATTERN'")
            rules[kind].append(re.compile(pattern))
    return rules


def matches(patterns, text):
    return [pattern.pattern for pattern in patterns if pattern.search(text)]
