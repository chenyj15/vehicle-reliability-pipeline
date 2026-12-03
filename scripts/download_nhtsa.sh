#!/usr/bin/env bash
# Download NHTSA ODI complaint flat files into data/raw/.
#
# Dataset page: https://www.nhtsa.gov/nhtsa-datasets-and-apis
# Layout:       https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt
#
# Usage:
#   scripts/download_nhtsa.sh                                  # full history (FLAT_CMPL.zip, large)
#   scripts/download_nhtsa.sh COMPLAINTS_RECEIVED_2020-2024.zip  # one 5-year slice, faster for dev
#
# File names on the NHTSA site can change; check the dataset page if a download 404s.
set -euo pipefail

FILE="${1:-FLAT_CMPL.zip}"
BASE="https://static.nhtsa.gov/odi/ffdd/cmpl"
OUT="data/raw"

mkdir -p "$OUT"
curl -fL --retry 3 -o "$OUT/$FILE" "$BASE/$FILE"
curl -fL --retry 3 -o "$OUT/CMPL.txt" "$BASE/CMPL.txt"
unzip -o "$OUT/$FILE" -d "$OUT"
ls -lh "$OUT"

echo
echo "Next: compare $OUT/CMPL.txt with src/vrp/schema.py (field order and count),"
echo "then split into batches:"
echo "  python scripts/split_into_batches.py --input $OUT/<extracted .txt> --out data/batches --backfill-through 2025-12-28 --weeks 12"
