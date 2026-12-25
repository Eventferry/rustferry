"""Turns the "Unreleased" part of CHANGELOG.md into the next version, in every file that names it.

Prints the version and then its changelog entries. Prints nothing if there is nothing to release.
With `check` as argument, fails unless the version in Cargo.toml may be published as it stands.

An entry that breaks code of our users starts with "**Breaking:**" or stands under "### Removed".
"""

import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

PACKAGE = r'(^name = "eventferry"\nversion = ")([^"]+)'


def current_version(root):
    return re.search(PACKAGE, (root / "Cargo.toml").read_text(), re.M)[2]


def sections(changelog):
    """The versions and their entries as a list of pairs, newest first."""
    found = re.findall(r"^## \[([^]]+)\][^\n]*\n(.*?)(?=^## \[|\Z)", changelog, re.M | re.S)
    return [(version, notes.strip()) for version, notes in found]


def has_entries(notes):
    return any(line and not line.startswith("#") for line in notes.splitlines())


def numbers(version):
    return tuple(map(int, version.split(".")))


def next_version(current, notes):
    major, minor, patch = numbers(current)
    if re.search(r"\*\*breaking|^### Removed", notes, re.M | re.I):
        return f"{major + 1}.0.0" if major else f"0.{minor + 1}.0"
    if major and re.search("^### Added", notes, re.M):
        return f"{major}.{minor + 1}.0"
    return f"{major}.{minor}.{patch + 1}"


def check(root):
    """Stops a version that holds more than its changelog says, or less than its number promises."""
    version = current_version(root)
    (top, notes), *older = sections((root / "CHANGELOG.md").read_text())
    if top != version or not has_entries(notes):
        raise SystemExit(f"{version} has no entries at the top of CHANGELOG.md, found [{top}] there")
    if older:
        needed = next_version(older[0][0], notes)
        if numbers(version) < numbers(needed):
            raise SystemExit(f"the entries of {version} need at least version {needed}")


def prepare(root, today, published):
    """Returns the new version and its entries, or None. Writes either every file or none.

    `published` is the changelog as it was released with the current version.
    """
    changelog = (root / "CHANGELOG.md").read_text()
    current = current_version(root)
    # Git puts the entry of an older branch there without a conflict.
    now, then = (dict(sections(text)).get(current, "") for text in (changelog, published))
    if len(re.findall("^- ", now, re.M)) > len(re.findall("^- ", then, re.M)):
        raise SystemExit(f'{current} is out: move its new entry in CHANGELOG.md to "Unreleased"')

    notes = dict(sections(changelog)).get("Unreleased", "")
    if not has_entries(notes):
        return None

    new = next_version(current, notes)
    exact = PACKAGE.replace('([^"]+)', re.escape(current) + '(?=")')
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
    here = Path(".")
    if sys.argv[1:] == ["check"]:
        check(here)
    else:
        old = ["git", "show", f"v{current_version(here)}:CHANGELOG.md"]
        published = subprocess.run(old, check=True, stdout=subprocess.PIPE, text=True).stdout
        release = prepare(here, datetime.now(timezone.utc).date(), published)
        if release:
            print(*release, sep="\n")
