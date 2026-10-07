#!/usr/bin/env bash
# One-shot: git init + commit + create private GitHub repo + push.
# Safe to re-run (skips steps already done). token.txt is excluded via .gitignore.
set -euo pipefail
cd "$(dirname "$0")"

git init -b main 2>/dev/null || true
git config user.name  >/dev/null 2>&1 || git config user.name  "adam0831"
git config user.email >/dev/null 2>&1 || git config user.email "happyweb@gmail.com"

git add -A
echo "== staged files =="; git diff --cached --name-only

if git rev-parse HEAD >/dev/null 2>&1; then
  echo "== already committed =="
else
  git commit -q -F - <<'MSG'
sysdash: zero-build system monitoring dashboard

Python stdlib + psutil backend (2s sampler, 10-min ring buffer, token
auth for LAN access) and a single vanilla-JS page with canvas charts:
CPU per core, memory/swap, disks, network, GPU via nvidia-smi,
temperatures, PSI, top processes, systemd services.

Co-Authored-By: Claude Code <noreply@anthropic.com>
MSG
fi

if git remote get-url origin >/dev/null 2>&1; then
  git push -u origin main
else
  gh repo create sysdash --private --source=. --push
fi

echo "== done: https://github.com/adam0831/sysdash =="
