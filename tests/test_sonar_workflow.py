"""Pins a CI setting that only shows on a ``workflow_run`` after a merge."""

import re
from pathlib import Path

_SONAR_PR = Path(__file__).parents[1] / ".github" / "workflows" / "sonar-pr.yml"
_HEAD_SHA = "${{ github.event.workflow_run.head_sha }}"


def _inputs_of(workflow: str, action: str) -> str:
    """Return the ``with:`` block of the only step that runs ``action``."""
    steps = re.split(r"^ {6}- ", workflow, flags=re.MULTILINE)
    (step,) = [step for step in steps if f"uses: {action}@" in step]
    (inputs,) = re.findall(r"^ {8}with:\n((?: {10}.*\n)+)", step, re.MULTILINE)
    return inputs


def test_sonar_pr_scan_reports_the_commit_it_checks_out() -> None:
    """Without the override, SonarCloud puts its PR check on the default branch."""
    workflow = _SONAR_PR.read_text(encoding="utf-8")
    checkout = _inputs_of(workflow, "actions/checkout")
    scan = _inputs_of(workflow, "SonarSource/sonarqube-scan-action")
    # Only the lines of the folded `args:` input reach the scanner.
    (args,) = re.findall(r"^ {10}args: >\n((?: {12}.*\n)+)", scan, re.MULTILINE)

    checked_out = re.findall(r"^ {10}ref: (.+)$", checkout, re.MULTILINE)
    reported = re.findall(r"^ +-Dsonar\.scm\.revision=(.+)$", args, re.MULTILINE)

    assert checked_out == [_HEAD_SHA]
    assert reported == [_HEAD_SHA]
