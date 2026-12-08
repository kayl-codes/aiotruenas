"""Pins a CI setting that only shows on a ``workflow_run`` after a merge."""

import re
from pathlib import Path

_SONAR_PR = Path(__file__).parents[1] / ".github" / "workflows" / "sonar-pr.yml"


def test_sonar_pr_scan_reports_the_commit_it_checks_out() -> None:
    """Without the override, SonarCloud puts its PR check on the default branch."""
    workflow = _SONAR_PR.read_text(encoding="utf-8")

    checked_out = re.findall(r"^ +ref: (.+)$", workflow, re.MULTILINE)
    reported = re.findall(r"^ +-Dsonar\.scm\.revision=(.+)$", workflow, re.MULTILINE)

    assert checked_out == ["${{ github.event.workflow_run.head_sha }}"]
    assert reported == checked_out
