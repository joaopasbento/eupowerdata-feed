#!/usr/bin/env bash
# git_push_retry.sh - put the commits of this run on top of main and push them, trying again when that fails.
#
# Other runs and workflows push to main too, so each attempt fetches and rebases
# on top of them before pushing. Each network operation of git has
# GIT_OP_TIMEOUT seconds (45): on 28 Nov 2026 at 03:07 one `git pull` waited
# 136 s for github.com and the step ran out of its 3 minutes on the first
# attempt. Up to 3 attempts, waiting longer after each failure (10 s, then 20 s:
# PUSH_RETRY_DELAYS). Never a force-push: main is protected (ruleset "Protect
# main"). Ends in error when the 3 attempts fail, with the commits left in this
# checkout for the next step that pushes.
set -uo pipefail

GIT_OP_TIMEOUT="${GIT_OP_TIMEOUT:-45}"
read -r -a DELAYS <<< "${PUSH_RETRY_DELAYS:-10 20}"
ATTEMPTS=$(( ${#DELAYS[@]} + 1 ))
REMOTE="${PUSH_REMOTE:-origin}"
BRANCH="${PUSH_BRANCH:-main}"

for attempt in $(seq 1 "$ATTEMPTS"); do
  # -k 10: a git that does not stop at the end of its time is killed 10 s later.
  if timeout -k 10 "$GIT_OP_TIMEOUT" git pull --rebase "$REMOTE" "$BRANCH" \
      && timeout -k 10 "$GIT_OP_TIMEOUT" git push "$REMOTE" "HEAD:$BRANCH"; then
    [ "$attempt" -gt 1 ] && echo "Pushed on attempt $attempt"
    exit 0
  fi
  git rebase --abort 2>/dev/null || true
  if [ "$attempt" -lt "$ATTEMPTS" ]; then
    wait_s="${DELAYS[$((attempt - 1))]}"
    echo "Push attempt $attempt failed - trying again in ${wait_s}s"
    sleep "$wait_s"
  fi
done
echo "::error::Could not push after $ATTEMPTS attempts"
exit 1
