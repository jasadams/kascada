#!/usr/bin/env bash
# Focused workflow qualification; all remote operations use temporary fixtures.
set -euo pipefail
project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$project_dir"
for suite in \
  scripts/check-ticket-in-flight-test.sh \
  scripts/mark-worktree-stranded-test.sh \
  scripts/mark-branch-stranded-test.sh \
  scripts/retire-worktree-test.sh \
  scripts/append-review-log-test.sh \
  scripts/lib/stale-tooling-guard-test.sh; do
  echo "Running $suite"
  bash "$suite"
done
python3 scripts/tests/test_backlog_tooling.py
python3 scripts/tests/test_review_hooks.py
python3 -m unittest discover -s scripts/tests -p test_storage_receipt_runner.py
