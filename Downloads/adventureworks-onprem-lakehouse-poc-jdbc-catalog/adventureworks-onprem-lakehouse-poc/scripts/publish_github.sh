#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_NAME="${1:-adventureworks-onprem-lakehouse-poc}"

if ! command -v git >/dev/null 2>&1; then
  echo "git is required. Install Git and retry." >&2
  exit 1
fi
if ! command -v gh >/dev/null 2>&1; then
  echo "GitHub CLI (gh) is required. Install it from https://cli.github.com/ and retry." >&2
  exit 1
fi
if ! gh auth status >/dev/null 2>&1; then
  echo "Authenticate first with: gh auth login" >&2
  exit 1
fi

cd "$ROOT_DIR"
if [[ ! -d .git ]]; then
  git init -b main
fi
if ! git config user.name >/dev/null; then
  echo "Set your Git identity first: git config user.name 'Your Name'" >&2
  exit 1
fi
if ! git config user.email >/dev/null; then
  echo "Set your Git identity first: git config user.email 'you@example.com'" >&2
  exit 1
fi

git add .
if ! git diff --cached --quiet; then
  git commit -m "Build on-prem AdventureWorks Apache lakehouse POC"
fi

# This intentionally creates a public repository because the exercise asks for
# a public reviewable code repo. Run only after reviewing files for secrets.
gh repo create "$REPO_NAME" --public --source="$ROOT_DIR" --remote=origin --push
printf '\nRepository published: %s\n' "$(git remote get-url origin)"
