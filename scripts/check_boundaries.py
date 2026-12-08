#!/usr/bin/env python3
import argparse
import json
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
ALLOWED_DEPENDENCIES = {
    "netaudio-core": set(),
    "netaudio-daemon": {"netaudio-core"},
    "netaudio-endpoint": {"netaudio-core"},
    "netaudio-engine": {"netaudio-daemon"},
    "netaudio-host-jack": {"netaudio-core", "netaudio-host-worker"},
    "netaudio-host-pulse": {"netaudio-core", "netaudio-host-worker"},
    "netaudio-host-worker": {"netaudio-core"},
}
COPYLEFT = re.compile(r"\b(?:AGPL|CC-BY-SA|EUPL|GPL|LGPL|OSL|SSPL)")


def acceptable(expression):
    if not expression:
        return False
    alternatives = re.split(r"\s+OR\s+|/", expression.strip("()"))
    return any(not COPYLEFT.search(alternative) for alternative in alternatives)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--offline", action="store_true")
    arguments = parser.parse_args()
    command = ["cargo", "metadata", "--locked", "--format-version", "1"]
    if arguments.offline:
        command.append("--offline")
    process = subprocess.run(command, capture_output=True, text=True, cwd=ROOT)
    if process.returncode != 0:
        sys.stderr.write(process.stderr)
        return process.returncode
    metadata = json.loads(process.stdout)
    members = set(metadata["workspace_members"])
    local = {package["name"] for package in metadata["packages"] if package["id"] in members}

    problems = []
    for package in sorted(metadata["packages"], key=lambda package: package["name"]):
        name = package["name"]
        if package["id"] in members:
            if name not in ALLOWED_DEPENDENCIES:
                problems.append(f"{name}: crate has no entry in ALLOWED_DEPENDENCIES")
                continue
            used = {dependency["name"] for dependency in package["dependencies"]} & local
            for dependency in sorted(used - ALLOWED_DEPENDENCIES[name]):
                problems.append(f"{name}: must not depend on {dependency}")
        elif not acceptable(package.get("license")) and not package.get("license_file"):
            problems.append(f"{name} {package['version']}: licence {package.get('license') or 'not declared'}")
    if not problems:
        return 0
    print("Dependency rules broken:", file=sys.stderr)
    for problem in problems:
        print(f"  {problem}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
