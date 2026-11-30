#!/usr/bin/env bash
# r2_price_history.sh - the Pro files of the price history in the private R2 bucket.
#
# The files of each zone and year and the daily means (data/price-history/<ZONE>/
# and data/price-history/daily/, see fetch_price_history.py) are sold in the Pro
# plan: since 26 Nov 2026 they are kept in the private Cloudflare R2 bucket
# eupowerdata-pro, under the same keys from price-history/ on (for example
# price-history/PT/2026.json), and not in this public repository. The index and
# the monthly means (data/price-history/index.json and monthly.json) stay public,
# in the repository, and are never sent to R2.
#
#   ./r2_price_history.sh down            get the Pro files from R2 into data/price-history/
#   ./r2_price_history.sh up              send the ones that changed, then check (below)
#   ./r2_price_history.sh check           fail unless every local Pro file is in R2 as it is here
#   ./r2_price_history.sh verify-content  download all of them apart and compare them byte by byte
#
# With the AWS CLI of the GitHub runners (no third-party action), and the token of
# the repository's secrets R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY, which only
# reads and writes objects of that bucket. Any failure ends the step in error.
set -euo pipefail

# The work is r2_sync.sh's; this keeps the public index and monthly means out of R2.
case "${1:-}" in
  down|up|check|verify-content)
    exec "$(dirname "$0")/r2_sync.sh" "$1" price-history/ data/price-history/ index.json monthly.json
    ;;
  *)
    echo "usage: $0 down | up | check | verify-content" >&2
    exit 2
    ;;
esac
