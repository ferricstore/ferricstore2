"""Controls for the parts scripts/check.sh runs in (ADR-070).

CI runs the parts side by side, so a part its workflow forgot would be a
check that silently never runs."""

import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
CHECK = ROOT / "scripts" / "check.sh"
WORKFLOW = ROOT / ".github" / "workflows" / "check.yml"


def parts_of_the_script():
    return re.search(r"^readonly all_parts='([^']+)'$", CHECK.read_text(), re.M)[1].split()


def run(script, *arguments):
    return subprocess.run(
        ["bash", str(script), *arguments], capture_output=True, text=True, check=False
    )


class CheckParts(unittest.TestCase):
    def test_every_part_runs_once_on_both_hosts(self):
        workflow = WORKFLOW.read_text()
        self.assertEqual(
            re.search(r"^        os: \[(.+)\]$", workflow, re.M)[1].split(", "),
            ["ubuntu-24.04", "macos-15"],
        )
        listed = re.search(r"^        parts: \[(.+)\]$", workflow, re.M)[1]
        run_by_ci = [part for entry in listed.split(", ") for part in entry.split()]
        self.assertEqual(sorted(run_by_ci), sorted(parts_of_the_script()))
        self.assertIn("run: bash scripts/check.sh ${{ matrix.parts }}\n", workflow)
        # Neither host may leave one out or go on after a failed one.
        for word in ("exclude:", "include:", "continue-on-error"):
            self.assertNotIn(word, workflow)

    def test_every_part_has_its_checks(self):
        script = CHECK.read_text()
        for part in parts_of_the_script():
            self.assertRegex(script, rf"(?m)^check_{part}\(\) {{$")

    def test_the_two_test_parts_are_the_workspace(self):
        script = CHECK.read_text()
        self.assertIn("bash scripts/run-tests.sh -p wf-node\n", script)
        self.assertIn(
            "bash scripts/run-tests.sh --workspace --exclude wf-node\n", script
        )

    def test_a_part_that_does_not_exist_is_refused(self):
        for asked in (["lnt"], ["lint", "tests"], [""], ["lint simulation"], ["*"]):
            answer = run(CHECK, *asked)
            self.assertEqual(answer.returncode, 2, asked)
            self.assertIn("Usage: bash scripts/check.sh", answer.stderr)


class Release(unittest.TestCase):
    """release.yml publishes only a commit that check.yml passed."""

    def step(self, runs):
        workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text()
        step = workflow.split("      - name: The checks passed for this commit\n")[1]
        script = step.split("        run: |\n")[1].split("\n      - name: ")[0]
        with tempfile.TemporaryDirectory() as directory:
            gh = Path(directory) / "gh"
            # As gh does: the runs of that commit which passed, through jq.
            gh.write_text(
                '#!/usr/bin/env bash\n[[ "$*" == *"--status success"* && "$*" == *"--commit "* ]] || exit 9\n'
                '[[ -n "$RUNS" ]] || exit 0\nexec jq "${!#}" <<<"$RUNS"\n'
            )
            gh.chmod(0o755)
            return subprocess.run(
                ["bash", "-e", "-o", "pipefail", "-c", script],
                capture_output=True,
                text=True,
                check=False,
                cwd=ROOT,
                env={**os.environ, "PATH": f"{directory}:{os.environ['PATH']}", "RUNS": runs, "GITHUB_REPOSITORY": "a/b"},
            )

    @unittest.skipIf(shutil.which("jq") is None, "jq is not here")
    def test_a_run_of_the_commit_itself_must_have_passed(self):
        self.assertEqual(self.step('[{"event": "push"}]').returncode, 0)
        self.assertEqual(self.step('[{"event": "pull_request"}, {"event": "workflow_dispatch"}]').returncode, 0)
        # A pull request's run is of its merge with main, and not of the commit.
        for runs in ("[]", '[{"event": "pull_request"}]', ""):
            answer = self.step(runs)
            self.assertEqual(answer.returncode, 1, runs)
            self.assertIn("::error::no finished run of check.yml passed", answer.stdout)


class SeedShares(unittest.TestCase):
    """scripts/simulate-seeds.sh gives each of several jobs its share."""

    def seeds(self, *arguments):
        with tempfile.TemporaryDirectory() as directory:
            scripts = Path(directory) / "scripts"
            scripts.mkdir()
            shutil.copy(ROOT / "scripts" / "simulate-seeds.sh", scripts)
            (scripts / "simulate.sh").write_text('echo "ran $WF_SIMULATION_SEEDS"\n')
            return run(scripts / "simulate-seeds.sh", *arguments)

    def ran(self, *arguments):
        answer = self.seeds(*arguments)
        self.assertEqual(answer.returncode, 0, answer.stderr)
        return [line[4:] for line in answer.stdout.splitlines() if line.startswith("ran ")]

    def test_without_a_share_all_seeds_run(self):
        self.assertEqual(self.ran("1000..3000"), ["1000..3000"])
        self.assertEqual(self.ran("1029"), ["1029"])

    def test_the_shares_are_all_the_seeds_and_each_once(self):
        for first, end, of in ((1000, 3000, 4), (7, 17, 4), (41466000, 41466003, 4), (5, 6, 3)):
            seeds = []
            for share in range(1, of + 1):
                for block in self.ran(f"{first}..{end}", f"{share}/{of}"):
                    low, high = map(int, block.split(".."))
                    self.assertLess(low, high)
                    seeds.extend(range(low, high))
            self.assertEqual(seeds, list(range(first, end)), (first, end, of))

    def test_one_seed_is_the_first_share_s(self):
        self.assertEqual(self.ran("1029", "1/4"), ["1029"])
        self.assertEqual(self.ran("1029", "2/4"), [])

    def test_a_share_that_does_not_exist_is_refused(self):
        for share in ("0/4", "5/4", "1/0", "1", "a/b", "01/4"):
            self.assertEqual(self.seeds("1..9", share).returncode, 2, share)

    def test_a_range_without_a_seed_is_refused(self):
        for seeds in ("2000..1000", "1000..1000", "0100..99"):
            for share in ("1/1", "1/4", "4/4"):
                answer = self.seeds(seeds, share)
                self.assertEqual((answer.returncode, answer.stdout), (2, ""), (seeds, share))


if __name__ == "__main__":
    unittest.main()
