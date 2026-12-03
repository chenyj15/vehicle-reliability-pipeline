#!/usr/bin/env bash
# Regenerate every table in docs/results/ (the numbers quoted in docs/FINDING.md).
# Requires a full NHTSA replay in ./warehouse (see README "Real NHTSA data").
set -euo pipefail
PY="${PY:-python}"
A=scripts/analysis

$PY $A/pipeline_stats.py

$PY $A/signal_events.py --since 2026-09-07 --out signal_events_recent

# Flags in the Jeep OTA week (back-test)
$PY $A/signal_events.py --since 2025-10-06 --until 2025-10-06 --make JEEP --list-cells --out signal_events_2025_10_06

# What the weekly detector flagged for the Honda/Acura EA26007 population before NHTSA opened it
$PY $A/signal_events.py --since 2025-01-01 --until 2026-11-09 --make HONDA --make ACURA \
  --model ODYSSEY --model PILOT --model PASSPORT --model RIDGELINE --model MDX --min-model-year 2024 \
  --list-cells --out honda_flags_before_ea26007

# Back-test: Jeep Wrangler 4xe over-the-air update, October 2025
$PY $A/keyword_trend.py --out jeep_wrangler_2025_ota \
  --make JEEP --model WRANGLER --since 2025-09-01 --until 2025-11-30 \
  --pattern update='UPDATE' --pattern mentions_4xe='4XE' \
  --focus-week 2025-10-06 --focus-pattern update

# Current signal 1: Honda / Acura auto start-stop no-restart, November 2026
$PY $A/keyword_trend.py --out honda_start_stop_2026 \
  --make HONDA --make ACURA --since 2026-07-13 \
  --pattern start_stop='START[ /-]*STOP|AUTO[ -]*STOP|IDLE[ -]*STOP|AUTO[ -]*START|(?:FAIL|WON.?T|NOT|UNABLE TO|DID NOT|DIDN.?T) (?:TO )?RE-?START' \
  --focus-week 2026-11-16 --focus-pattern start_stop

# Same symptom, longer view: monthly, limited to the EA26007 population (MY2024+ of the five models)
$PY $A/keyword_trend.py --out honda_start_stop_monthly \
  --make HONDA --make ACURA --model ODYSSEY --model PILOT --model PASSPORT --model RIDGELINE --model MDX \
  --min-model-year 2024 --since 2024-01-01 --freq month \
  --pattern start_stop='START[ /-]*STOP|AUTO[ -]*STOP|IDLE[ -]*STOP|AUTO[ -]*START|(?:FAIL|WON.?T|NOT|UNABLE TO|DID NOT|DIDN.?T) (?:TO )?RE-?START'

# Keyword precision check (prints 20 random matched texts to the terminal; read them by hand):
#   python scripts/analysis/keyword_trend.py --out honda_precision_check --make HONDA --make ACURA \
#     --model ODYSSEY --model PILOT --model PASSPORT --model RIDGELINE --model MDX --min-model-year 2024 \
#     --since 2025-07-01 --until 2025-12-31 --pattern start_stop='<same regex>' --focus-pattern start_stop --samples 20

# Current signal 2: Jeep Wrangler 4xe after recall 68C (25V-741) remedy, September 2026
$PY $A/keyword_trend.py --out jeep_wrangler_2026_68c \
  --make JEEP --model WRANGLER --since 2026-07-06 \
  --pattern recall_68c='(?<![0-9])68 ?C(?![A-Z0-9])' \
  --pattern hybrid_or_hv='HIGH ?VOLTAGE|HV BATTERY|HYBRID|4XE|PLUG-?IN|CHARG' \
  --pattern after_remedy='AFTER (?:THE )?(?:68C|RECALL|SOFTWARE|UPDATE|REPAIR)' \
  --focus-week 2026-09-14 --focus-pattern recall_68c
