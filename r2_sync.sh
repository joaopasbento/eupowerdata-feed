#!/usr/bin/env bash
# r2_sync.sh - a folder of data/ kept in the private R2 bucket eupowerdata-pro.
#
#   ./r2_sync.sh down|up|check|verify-content PREFIX LOCAL_DIR [NAME_LEFT_OUT ...]
#
#   down            get the objects under PREFIX into LOCAL_DIR
#   up              send the local files that changed, then check (below)
#   check           fail unless every local file is in R2 as it is here
#   verify-content  download them all apart and compare them byte by byte
#
# Files named NAME_LEFT_OUT (anywhere in the folder) are never sent nor got:
# r2_price_history.sh leaves out the public index.json and monthly.json. Used
# for price-history/ (the Pro files of the price history), analysis/ (the
# analyses of the Pro plan) and production/ (their inputs). With the AWS CLI of
# the GitHub runners (no third-party action) and the token of the repository's
# secrets R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY, which only reads and writes
# objects of that bucket. Any failure ends the step in error.
set -euo pipefail

: "${AWS_ACCESS_KEY_ID:?the secret R2_ACCESS_KEY_ID is not set}"
: "${AWS_SECRET_ACCESS_KEY:?the secret R2_SECRET_ACCESS_KEY is not set}"
export AWS_DEFAULT_REGION=auto
# R2 does not take every checksum header recent AWS CLIs send by default.
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required

ENDPOINT='https://6187e69a7e7186410b61ab5bc9c79105.r2.cloudflarestorage.com'
ACTION="${1:-}"; PREFIX="${2:-}"; LOCAL="${3:-}"
if [ -z "$ACTION" ] || [ -z "$PREFIX" ] || [ -z "$LOCAL" ]; then
  echo "usage: $0 down|up|check|verify-content PREFIX LOCAL_DIR [NAME_LEFT_OUT ...]" >&2
  exit 2
fi
shift 3
REMOTE="s3://eupowerdata-pro/${PREFIX%/}/"
LOCAL="${LOCAL%/}/"
LEFT_OUT=(--exclude '*.tmp' --exclude '.*')
FIND_LEFT_OUT=()
for name in "$@"; do
  LEFT_OUT+=(--exclude "$name" --exclude "*/$name")
  FIND_LEFT_OUT+=(! -name "$name")
done

kept_files() {
  find "$LOCAL" -type f -name '*.json' ! -name '.*' "${FIND_LEFT_OUT[@]}" | sort
}

check() {
  local pending
  pending=$(aws s3 sync "$LOCAL" "$REMOTE" --endpoint-url "$ENDPOINT" --dryrun "${LEFT_OUT[@]}")
  if [ -n "$pending" ]; then
    echo "::error::files of ${PREFIX} not in R2 as they are here:"
    echo "$pending"
    exit 1
  fi
  echo "R2: all $(kept_files | wc -l | tr -d ' ') files of ${PREFIX} are there as they are here"
}

case "$ACTION" in
  down)
    mkdir -p "$LOCAL"
    aws s3 sync "$REMOTE" "$LOCAL" --endpoint-url "$ENDPOINT" --only-show-errors "${LEFT_OUT[@]}"
    echo "R2: got $(kept_files | wc -l | tr -d ' ') files of ${PREFIX}"
    ;;
  up)
    aws s3 sync "$LOCAL" "$REMOTE" --endpoint-url "$ENDPOINT" "${LEFT_OUT[@]}" | sed 's/^/  /'
    check
    ;;
  check)
    check
    ;;
  verify-content)
    apart=$(mktemp -d)
    aws s3 sync "$REMOTE" "$apart/" --endpoint-url "$ENDPOINT" --only-show-errors "${LEFT_OUT[@]}"
    here=$(kept_files | wc -l | tr -d ' ')
    there=$(cd "$apart" && find . -type f -name '*.json' | wc -l | tr -d ' ')
    diff_args=(-rq)
    for name in "$@"; do diff_args+=(--exclude "$name"); done
    if ! diff "${diff_args[@]}" "$LOCAL" "$apart/"; then
      echo "::error::the files of ${PREFIX} in R2 differ from those here"
      exit 1
    fi
    if [ "$here" != "$there" ]; then
      echo "::error::$here files of ${PREFIX} here, $there in R2"
      exit 1
    fi
    echo "R2: the $there files of ${PREFIX} are byte for byte those here"
    ;;
  *)
    echo "unknown action: $ACTION" >&2
    exit 2
    ;;
esac
