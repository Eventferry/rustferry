"""Turns the "Unreleased" part of CHANGELOG.md into the next version, in every file that names it.

Prints the version and then its changelog entries. Prints nothing if there is nothing to release.
An entry that breaks code of our users starts with "**Breaking:**" or stands under "### Removed".
"""

import re
from datetime import datetime, timezone
from pathlib import Path


def next_version(current, notes):
    major, minor, patch = map(int, current.split("."))
    if "**Breaking:**" in notes or re.search("^### Removed", notes, re.M):
        return f"{major + 1}.0.0" if major else f"0.{minor + 1}.0"
    if major and re.search("^### Added", notes, re.M):
        return f"{major}.{minor + 1}.0"
    return f"{major}.{minor}.{patch + 1}"


def prepare(root, today):
    """Returns the new version and its entries, or None. Writes either every file or none."""
    changelog = (root / "CHANGELOG.md").read_text()
    unreleased = re.search(r"^## \[Unreleased\]\n(.*?)(?=^## \[|\Z)", changelog, re.M | re.S)
    notes = unreleased[1].strip() if unreleased else ""
    if not any(line and not line.startswith("#") for line in notes.splitlines()):
        return None

    package = r'(^name = "eventferry"\nversion = ")([^"]+)'
    current = re.search(package, (root / "Cargo.toml").read_text(), re.M)[2]
    new = next_version(current, notes)
    exact = package.replace('([^"]+)', re.escape(current) + '(?=")')
    in_readme = r'(eventferry = \{ version = ")' + re.escape(current.rpartition(".")[0]) + '(?=")'
    changed = {}
    for name, pattern, replacement in [
        ("CHANGELOG.md", r"^()## \[Unreleased\]$", f"## [{new}] - {today}"),
        ("Cargo.toml", exact, new),
        ("Cargo.lock", exact, new),
        ("README.md", in_readme, new.rpartition(".")[0]),
    ]:
        text = (root / name).read_text()
        changed[name], count = re.subn(pattern, rf"\g<1>{replacement}", text, flags=re.M)
        if count != 1:
            raise SystemExit(f"{name}: expected the version once, found it {count} times")
    for name, text in changed.items():
        (root / name).write_text(text)
    return new, notes


if __name__ == "__main__":
    release = prepare(Path("."), datetime.now(timezone.utc).date())
    if release:
        print(*release, sep="\n")
