#!/usr/bin/env bash
# INF-01: protect `main` (PR required, 1 approval, code-owner review, CI jobs `checks` + `infra` green, no force push).
# Needs the GitHub CLI logged in as a repo ADMIN (the repo owner): gh auth login
# Usage: github-protect-main.sh [owner/repo]   (default: parsed from `git remote get-url origin`)
set -euo pipefail
command -v gh >/dev/null || { echo "install GitHub CLI: https://cli.github.com"; exit 1; }

REPO="${1:-$(git remote get-url origin | sed -E 's#(git@github.com:|https://github.com/)##; s#\.git$##')}"
echo "protecting main of $REPO"

gh api -X PUT "repos/$REPO/branches/main/protection" -H "Accept: application/vnd.github+json" --input - <<'EOF'
{
  "required_status_checks": {"strict": true, "contexts": ["checks", "infra"]},
  "enforce_admins": false,
  "required_pull_request_reviews": {
    "required_approving_review_count": 1,
    "require_code_owner_reviews": true,
    "dismiss_stale_reviews": true
  },
  "restrictions": null,
  "allow_force_pushes": false,
  "allow_deletions": false,
  "required_conversation_resolution": true
}
EOF
echo "done. Verify: gh api repos/$REPO/branches/main/protection --jq '.required_status_checks.contexts'"
