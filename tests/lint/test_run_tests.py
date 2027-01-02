"""Controls for scripts/run-tests.sh (ADR-070), on a cargo that only says what
it was asked: a program that fails or does not run must fail the run."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "run-tests.sh"

CARGO = r"""#!/usr/bin/env bash
printf '%s\n' "$*" >>"$FAKE/asked"
case "$*" in
    *--no-run*)
        [[ -z "${BROKEN:-}" ]] || { echo 'error: no such thing' >&2; exit 101; }
        {
            echo '  Executable unittests src/lib.rs (/t/debug/deps/wf_a-0123456789abcdef)'
            echo '  Executable unittests src/main.rs (/t/debug/deps/wf_b-0123456789abcdef)'
            echo '  Executable benches/slow-one.rs (/t/debug/deps/slow-one-0123456789abcdef)'
            echo '  Executable tests/queue/main.rs (/t/debug/deps/queue-0123456789abcdef)'
        } >&2
        ;;
    *"--lib --bins"*)
        printf '     Running unittests src/lib.rs (x)\n     Running unittests src/main.rs (x)\n'
        printf 'test result: ok. 7 passed; 0 failed\ntest result: ok. 1 passed; 0 failed\n'
        ;;
    *"--test queue"*)
        [[ -n "${SKIPPED:-}" ]] || printf '     Running tests/queue/main.rs (x)\n'
        if [[ -n "${FAILING:-}" ]]; then
            printf 'test a ... FAILED\n\nfailures:\n\n---- a stdout ----\nwhy it failed\n'
            exit 101
        fi
        printf 'test result: ok. 30 passed; 0 failed\n'
        ;;
    *"--bench slow-one"*) printf '     Running benches/slow-one.rs (x)\n' ;;
    *--doc*) printf 'test result: ok. 2 passed; 0 failed\n' ;;
    *) exit 3 ;;
esac
"""


class RunTests(unittest.TestCase):
    def run_script(self, *arguments, **settings):
        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / "cargo"
            cargo.write_text(CARGO)
            cargo.chmod(0o755)
            answer = subprocess.run(
                ["bash", str(SCRIPT), *arguments],
                capture_output=True,
                text=True,
                check=False,
                env={
                    "PATH": f"{directory}:{os.environ['PATH']}",
                    "FAKE": directory,
                    "TMPDIR": directory,
                    **settings,
                },
            )
            asked = Path(directory) / "asked"
            left = sorted(path.name for path in Path(directory).iterdir())
            self.assertEqual(left, ["asked", "cargo"] if asked.exists() else ["cargo"])
            return answer, asked.read_text().splitlines() if asked.exists() else []

    def test_every_program_runs_once_with_the_packages_named(self):
        answer, asked = self.run_script("--workspace", "--exclude", "wf-node", WF_TEST_THREADS="5")
        self.assertEqual(answer.returncode, 0, answer.stdout + answer.stderr)
        packages = "test --workspace --exclude wf-node"
        self.assertEqual(asked[0], f"{packages} --all-targets --locked --no-run")
        self.assertEqual(
            sorted(asked[1:]),
            [
                f"{packages} --locked --no-fail-fast --bench slow-one",
                f"{packages} --locked --no-fail-fast --doc",
                f"{packages} --locked --no-fail-fast --lib --bins -- --test-threads 5",
                f"{packages} --locked --no-fail-fast --test queue -- --test-threads 5",
            ],
        )
        self.assertIn("Passed: 40 tests in 4 programs and the doctests\n", answer.stdout)

    def test_a_program_that_fails_fails_the_run_and_says_why(self):
        answer, asked = self.run_script("-p", "wf-node", FAILING="1")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("FAILED: test:queue\nfailures:", answer.stdout)
        self.assertIn("why it failed", answer.stdout)
        # The others run all the same.
        self.assertEqual(len(asked), 5)

    def test_a_program_that_did_not_run_fails_the_run(self):
        answer, _ = self.run_script("-p", "wf-node", SKIPPED="1")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("Built 4 test programs and ran 3\n", answer.stderr)

    def test_a_build_that_fails_is_shown(self):
        answer, asked = self.run_script("-p", "wf-node", BROKEN="1")
        self.assertNotEqual(answer.returncode, 0)
        self.assertIn("error: no such thing", answer.stderr)
        self.assertEqual(len(asked), 1)

    def test_it_asks_which_packages(self):
        answer, asked = self.run_script()
        self.assertEqual((answer.returncode, asked), (2, []))


if __name__ == "__main__":
    unittest.main()
