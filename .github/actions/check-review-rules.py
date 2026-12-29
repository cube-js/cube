#!/usr/bin/env python3
"""Checks the format of .github/review-rules and .github/architecture-rules.

The format itself is described in the README of each directory.
"""

import fnmatch
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RULES = ROOT / ".github/review-rules"
DECISIONS = ROOT / ".github/architecture-rules"
AGENTS = ROOT / ".claude/agents"
MAX_RULE_LENGTH = 280

errors = []


def error(path, message):
    errors.append(f"{path.relative_to(ROOT)}: {message}")


def rule_files(directory):
    return sorted(p for p in directory.glob("*.md") if p.name != "README.md")


def reviewer_slugs():
    slugs = set()
    for name in ("cube-review-general", "cube-review-security"):
        path = AGENTS / f"{name}.md"
        listed = re.search(r"names one of these slugs:(.*?)\.\n", path.read_text(), re.S)
        if listed:
            slugs.update(re.findall(r"`([a-z-]+)`", listed.group(1)))
        else:
            error(path, "no list of criterion slugs found")
    return slugs


def sections(path):
    """Yields (criterion, heading, body) for every `###` section."""
    criterion = heading = None
    body = []
    for line in path.read_text().splitlines():
        if line.startswith(("## ", "### ")):
            if heading:
                yield criterion, heading, "\n".join(body).strip()
            heading, body = None, []
            if line.startswith("### "):
                heading = line[4:].strip()
            else:
                criterion = line[3:].strip()
        else:
            body.append(line)
    if heading:
        yield criterion, heading, "\n".join(body).strip()


def check_rules():
    slugs = reviewer_slugs()
    seen = {}
    for path in rule_files(RULES):
        for criterion, heading, body in sections(path):
            if criterion not in slugs:
                error(path, f"'{heading}' is under '{criterion}', which no reviewer applies")
            if not body:
                error(path, f"'{heading}' has no body")
            if len(body) > MAX_RULE_LENGTH:
                error(path, f"'{heading}' is {len(body)} characters, over {MAX_RULE_LENGTH}")
            if heading in seen:
                error(path, f"'{heading}' is already in {seen[heading]}")
            seen[heading] = path.name


def check_decisions():
    for path in rule_files(DECISIONS):
        for _, heading, body in sections(path):
            owners = re.findall(r"^\*\*Owner:\*\* (.*)$", body, re.M)
            if len(owners) != 1 or not re.fullmatch(r"@[A-Za-z0-9-]+", owners[0]):
                error(path, f"'{heading}' needs exactly one '**Owner:** @handle' line")


def check_manifest(directory, tracked):
    manifest = directory / "manifest.txt"
    mapped = set()
    for number, line in enumerate(manifest.read_text().splitlines(), 1):
        if not line or line.startswith("#"):
            continue
        glob, _, name = line.partition("\t")
        if not name or "\t" in name:
            error(manifest, f"line {number} is not <glob><TAB><file>")
            continue
        mapped.add(name)
        if not (directory / name).is_file():
            error(manifest, f"line {number} names {name}, which does not exist")
        if not any(fnmatch.fnmatchcase(path, glob) for path in tracked):
            error(manifest, f"line {number}: '{glob}' matches no tracked file")
    for path in rule_files(directory):
        if path.name != "cross-cutting.md" and path.name not in mapped:
            error(path, "is not in manifest.txt, so it is never read")


tracked_files = subprocess.run(
    ["git", "ls-files"], cwd=ROOT, check=True, capture_output=True, text=True
).stdout.splitlines()

check_rules()
check_decisions()
check_manifest(RULES, tracked_files)
check_manifest(DECISIONS, tracked_files)

for message in errors:
    print(message, file=sys.stderr)
sys.exit(1 if errors else 0)
