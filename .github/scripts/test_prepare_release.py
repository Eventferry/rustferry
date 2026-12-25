import tempfile
import unittest
import unittest.mock
from datetime import date
from pathlib import Path

from prepare_release import check, next_version, prepare

REPOSITORY = Path(__file__).parents[2]

FILES = {
    "Cargo.toml": '[package]\nname = "eventferry"\nversion = "0.2.1"\nrust-version = "1.94"\n\n'
    '[dependencies]\nother = { version = "0.2.1" }\n',
    "Cargo.lock": '[[package]]\nname = "bytes"\nversion = "0.2.1"\n\n'
    '[[package]]\nname = "eventferry"\nversion = "0.2.1"\n',
    "README.md": 'eventferry = { version = "0.2", features = ["kafka"] }\n',
}
RELEASED = "## [0.2.1] - 2026-12-25\n\n### Added\n\n- **Breaking:** topics.\n"


class Files(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def write(self, changelog, files=FILES):
        self.before = {**files, "CHANGELOG.md": f"# Changelog\n\n{changelog}"}
        for name, text in self.before.items():
            (self.root / name).write_text(text)

    def prepare(self, unreleased, released=RELEASED):
        self.write(unreleased + released)
        return prepare(self.root, date(2027, 1, 5), published=f"# Changelog\n\n{RELEASED}")

    def read(self, name):
        return (self.root / name).read_text()

    def assert_untouched(self):
        self.assertEqual({name: self.read(name) for name in self.before}, self.before)


class PrepareTest(Files):
    def test_a_compatible_change_raises_the_last_number_everywhere(self):
        notes = "### Fixed\n\n- A bug."
        self.assertEqual(self.prepare(f"## [Unreleased]\n\n{notes}\n\n"), ("0.2.2", notes))

        changelog = f"# Changelog\n\n## [0.2.2] - 2027-01-05\n\n{notes}\n\n{RELEASED}"
        self.assertEqual(self.read("CHANGELOG.md"), changelog)
        self.assertIn('name = "eventferry"\nversion = "0.2.2"\n', self.read("Cargo.toml"))
        self.assertIn('other = { version = "0.2.1" }', self.read("Cargo.toml"))
        self.assertIn('name = "eventferry"\nversion = "0.2.2"\n', self.read("Cargo.lock"))
        self.assertIn('name = "bytes"\nversion = "0.2.1"\n', self.read("Cargo.lock"))
        self.assertEqual(self.read("README.md"), FILES["README.md"])

    def test_a_breaking_change_also_raises_the_version_in_the_readme(self):
        version, _ = self.prepare("## [Unreleased]\n\n### Changed\n\n- **Breaking:** renamed.\n\n")
        self.assertEqual(version, "0.3.0")
        self.assertIn('{ version = "0.3", ', self.read("README.md"))

    def test_without_an_entry_nothing_changes(self):
        for unreleased in ["", "## [Unreleased]\n\n", "## [Unreleased]\n\n### Added\n\n"]:
            with self.subTest(unreleased):
                self.assertIsNone(self.prepare(unreleased))
                self.assert_untouched()

    def test_a_file_that_does_not_fit_stops_it_before_anything_is_written(self):
        FILES_WITHOUT_LOCK = {**FILES, "Cargo.lock": 'name = "eventferry"\nversion = "0.1.9"\n'}
        with unittest.mock.patch.dict(FILES, FILES_WITHOUT_LOCK):
            with self.assertRaisesRegex(SystemExit, "Cargo.lock"):
                self.prepare("## [Unreleased]\n\n- Something.\n\n")
            self.assert_untouched()


    def test_an_entry_under_a_version_that_is_out_is_reported(self):
        late = RELEASED + "- From an older branch.\n"
        for unreleased in ["", "## [Unreleased]\n\n- Something.\n\n"]:
            with self.subTest(unreleased):
                with self.assertRaisesRegex(SystemExit, "0.2.1 is out"):
                    self.prepare(unreleased, late)
                self.assert_untouched()
        corrected = RELEASED.replace("topics", "Kafka topics")
        self.assertIsNone(self.prepare("", corrected))

    def test_fits_the_files_of_this_repository(self):
        files = {name: (REPOSITORY / name).read_text() for name in FILES}
        changelog = (REPOSITORY / "CHANGELOG.md").read_text()
        released = changelog[changelog.index("## [0.") :]
        self.write("## [Unreleased]\n\n- **Breaking:** something.\n\n" + released, files)
        version, _ = prepare(self.root, date(2027, 1, 5), published=changelog)
        self.assertIn(f'version = "{version}"', self.read("Cargo.toml"))
        check(self.root)


class CheckTest(Files):
    """What may go to crates.io. Cargo.toml says 0.2.1."""

    def check(self, changelog):
        self.write(changelog)
        check(self.root)

    def test_accepts_what_prepare_made(self):
        for notes in ["### Added\n\n- A.", "### Changed\n\n- **Breaking:** A."]:
            with self.subTest(notes):
                self.prepare(f"## [Unreleased]\n\n{notes}\n\n")
                check(self.root)

    def test_accepts_a_larger_step_and_a_first_version(self):
        self.check("## [0.2.1] - d\n\n- A.\n\n## [0.1.9] - d\n\n- B.\n")
        self.check("## [0.2.1] - d\n\n- A.\n")

    def test_refuses_entries_that_no_release_pull_request_has_seen(self):
        with self.assertRaisesRegex(SystemExit, "Unreleased"):
            self.check("## [Unreleased]\n\n- New.\n\n" + RELEASED)

    def test_refuses_a_version_without_entries_of_its_own(self):
        for changelog in ["## [0.2.0] - d\n\n- A.\n", "## [0.2.1] - d\n\n### Added\n\n"]:
            with self.subTest(changelog), self.assertRaisesRegex(SystemExit, "0.2.1"):
                self.check(changelog)

    def test_refuses_a_breaking_change_in_a_compatible_version(self):
        with self.assertRaisesRegex(SystemExit, "0.3.0"):
            self.check(RELEASED + "\n## [0.2.0] - d\n\n- A.\n")


class NextVersionTest(unittest.TestCase):
    def test_follows_semantic_versioning_as_cargo_reads_it(self):
        added, fixed = "### Added\n\n- A.", "### Fixed\n\n- A."
        breaking, removed = "### Fixed\n\n- **Breaking:** A.", "### Removed\n\n- A."
        for current, notes, expected in [
            ("0.2.9", added, "0.2.10"),
            ("0.2.9", fixed, "0.2.10"),
            ("0.2.9", breaking, "0.3.0"),
            ("0.2.9", removed, "0.3.0"),
            ("0.2.9", "- **BREAKING CHANGE**: A.", "0.3.0"),
            ("1.2.3", fixed, "1.2.4"),
            ("1.2.3", added, "1.3.0"),
            ("1.2.3", breaking, "2.0.0"),
        ]:
            with self.subTest(current=current, notes=notes):
                self.assertEqual(next_version(current, notes), expected)


if __name__ == "__main__":
    unittest.main()
