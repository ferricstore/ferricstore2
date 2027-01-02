"""Controls for scripts/run-tests.sh (ADR-070), on a small package of its own
and the real cargo: what cargo prints is what the script has to understand. A
program that fails or does not run must fail the run."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "run-tests.sh"

TEST = "#[test]\nfn holds() {}\n"
ODD = "a 'b' \"c\" $HOME `d` \\ e\n f"
PACKAGE = {
    "Cargo.toml": """[package]
name = "two-words"
version = "0.0.0"
edition = "2024"

[[bench]]
name = "slow-one"
harness = false

[workspace]
""",
    "Cargo.lock": 'version = 4\n\n[[package]]\nname = "two-words"\nversion = "0.0.0"\n',
    "src/lib.rs": f"//! ```\n//! assert!(two_words::yes());\n//! ```\n\npub fn yes() -> bool {{ true }}\n\n{TEST}",
    "src/main.rs": f"fn main() {{}}\n\n{TEST}",
    "examples/shown.rs": f"fn main() {{}}\n\n{TEST}",
    "benches/slow-one.rs": "fn main() {}\n",
    "tests/my-test.rs": '''#[test]
fn it_gets_what_cargo_gives() {
    let here = env!("CARGO_MANIFEST_DIR");
    assert_eq!(std::env::var("CARGO_MANIFEST_DIR").as_deref(), Ok(here));
    assert_eq!(std::env::var("CARGO_PKG_NAME").as_deref(), Ok("two-words"));
    let here = std::fs::canonicalize(here);
    assert_eq!(here.ok(), std::env::current_dir().and_then(std::fs::canonicalize).ok());
    assert_eq!(std::env::var("ODD").ok().as_deref(), option_env!("SAME_ODD"));
    let threads = std::env::var("THREADS").unwrap_or("8".to_owned());
    let given: Vec<_> = std::env::args().skip(1).collect();
    assert_eq!(given, ["--test-threads", &threads]);
}
''',
    # On a Mac cargo takes the program away and puts it back, each time it runs.
    "tests/starts-it.rs": '''use std::os::unix::fs::MetadataExt;

#[test]
fn the_packages_own_program_stays_where_it_is() {
    let program = env!("CARGO_BIN_EXE_two-words");
    let is = || std::fs::metadata(program).map(|is| (is.ino(), is.ctime_nsec())).ok();
    let was = is();
    assert!(was.is_some());
    std::thread::sleep(std::time::Duration::from_secs(1));
    assert_eq!(is(), was);
}
''',
    "tests/queue/main.rs": f"""{TEST}
#[test]
fn asked() {{
    assert!(std::env::var_os("FAILING").is_none(), "why it failed");
}}
""",
}

# The real cargo, which for some of the tests leaves out a part of its work.
CARGO = """#!/usr/bin/env bash
printf '%s\\n' "$*" >>"$ASKED"
if [[ -n "${SILENT:-}" && "$*" == *--all-targets* ]]; then
    exec "$REAL_CARGO" "$@" >/dev/null
fi
"$REAL_CARGO" "$@" || exit
if [[ -n "${SKIPPED:-}" && "$*" == *--all-targets* ]]; then
    rm "$WF_RUN_LOGS"/starts/queue-*
fi
"""

PASSED = "Passed: 8 tests in 7 programs and the doctests\n"


class RunTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        for name, text in PACKAGE.items():
            path = cls.root / "package" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        (cls.root / "package" / "scripts").mkdir()
        shutil.copy(SCRIPT, cls.root / "package" / "scripts")
        (cls.root / "bin").mkdir()
        cargo = cls.root / "bin" / "cargo"
        cargo.write_text(CARGO)
        cargo.chmod(0o755)
        (cls.root / "tmp").mkdir()

    def run_script(self, *arguments, **settings):
        asked = self.root / "asked"
        asked.unlink(missing_ok=True)
        own = {name: value for name, value in os.environ.items() if not name.startswith(("CARGO_TERM_", "WF_TEST_"))}
        answer = subprocess.run(
            ["bash", str(self.root / "package" / "scripts" / "run-tests.sh"), *arguments],
            capture_output=True,
            text=True,
            check=False,
            env={
                **own,
                "ASKED": str(asked),
                "CARGO_TARGET_DIR": str(self.root / "target"),
                "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}",
                "REAL_CARGO": shutil.which("cargo"),
                "TMPDIR": str(self.root / "tmp"),
                **settings,
            },
        )
        self.assertEqual(list((self.root / "tmp").iterdir()), [])
        return answer, asked.read_text().splitlines() if asked.exists() else []

    def test_cargo_builds_them_and_each_runs_once_with_no_cargo_beside_it(self):
        answer, asked = self.run_script("-p", "two-words")
        self.assertEqual(answer.returncode, 0, answer.stdout + answer.stderr)
        self.assertEqual(len(asked), 2, asked)
        self.assertTrue(asked[0].startswith("test -p two-words --all-targets --locked "), asked[0])
        self.assertEqual(asked[1], "test -p two-words --locked --doc")
        ran = sorted(line.split(",")[0] for line in answer.stdout.splitlines() if line.startswith("ok: "))
        programs = ["bench:slow-one", "doctests", "example:shown", "test:my-test", "test:queue", "test:starts-it"]
        self.assertEqual(ran, [f"ok: {name}" for name in [*programs, "unit:two-words", "unit:two_words"]])
        self.assertIn(PASSED, answer.stdout)

    def test_a_program_gets_what_it_gets_from_cargo(self):
        answer, _ = self.run_script("-p", "two-words", WF_TEST_THREADS="5", THREADS="5", ODD=ODD, SAME_ODD=ODD)
        self.assertEqual(answer.returncode, 0, answer.stdout + answer.stderr)
        self.assertIn(PASSED, answer.stdout)

    def test_how_the_caller_has_cargo_speak_changes_nothing(self):
        # GitHub's jobs ask for colours, and the names of the programs came
        # between escapes that the script did not know: it ran none and passed.
        for setting in ({"CARGO_TERM_COLOR": "always", "CARGO_TERM_VERBOSE": "true"}, {"CARGO_TERM_QUIET": "true"}):
            with self.subTest(setting):
                answer, asked = self.run_script("--workspace", **setting)
                self.assertEqual(answer.returncode, 0, answer.stdout + answer.stderr)
                self.assertEqual(len(asked), 2)
                self.assertIn(PASSED, answer.stdout)

    def test_a_program_that_fails_fails_the_run_and_says_why(self):
        answer, _ = self.run_script("-p", "two-words", FAILING="1")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("FAILED: test:queue\nfailures:", answer.stdout)
        self.assertIn("why it failed", answer.stdout)
        # The others run all the same.
        self.assertEqual(answer.stdout.count("\nok: "), 7, answer.stdout)

    def test_a_program_that_did_not_run_fails_the_run(self):
        answer, _ = self.run_script("-p", "two-words", SKIPPED="1")
        self.assertNotEqual(answer.returncode, 0)
        self.assertRegex(answer.stderr, r"\ABuilt and not started:\nqueue-[0-9a-f]+\n\Z")

    def test_a_cargo_that_names_no_program_fails_the_run(self):
        answer, asked = self.run_script("-p", "two-words", SILENT="1")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("cargo named no test program for: -p two-words\n", answer.stderr)
        self.assertEqual(len(asked), 1)

    def test_a_build_that_fails_is_shown(self):
        answer, asked = self.run_script("-p", "no-such-package")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("no-such-package", answer.stderr)
        self.assertEqual(len(asked), 1)

    def test_it_asks_which_packages(self):
        answer, asked = self.run_script()
        self.assertEqual((answer.returncode, asked), (2, []))


if __name__ == "__main__":
    unittest.main()
