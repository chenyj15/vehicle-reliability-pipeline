# Field Signal Findings: NHTSA Vehicle Complaints through November 2026

**Author:** Yunjia · **Data:** NHTSA ODI complaints received through the week of 2026-11-23 · **Pipeline run:** `20261203T164949Z-e685e3`

Every number below is in a file under [`docs/results/`](results/), produced by
`make analysis` ([`scripts/analysis/run_all.sh`](../scripts/analysis/run_all.sh)).
External dates (updates, recalls, investigations) come from public reporting and are cited at the end.

## Summary

1. **Back-test passed.** The pipeline flagged the October 2025 Jeep Wrangler 4xe
   over-the-air update failure in the first weekly batch that contained it:
   190 complaints that week against a normal 14–26, of which 147 mention an update.
2. **Priority 1: Honda/Acura auto start-stop no-restart, MY2024–2026.** Complaints
   rose steadily for 14 months (from ~0 a month in early 2025 to 141 in November 2026,
   55% of all complaints for these vehicles) before NHTSA opened an engineering analysis
   (EA26007) on 2026-11-13. The weekly detector caught only scattered fragments of
   that trend. The first check I would run is in §3.
3. **Priority 2: Jeep Wrangler 4xe complaints after the recall 68C remedy.** A one-week
   spike in September 2026 that looks like a coordinated reporting push, not a new
   failure. It should be watched, but it is less urgent.
4. **Pipeline lesson.** Weekly spike detection by component group catches acute
   events, but it splits slow, cross-model problems into small unrelated flags.
   Symptom tags and a long-window trend test are the next additions (§5).

## 1. Data and method

| | |
|---|---|
| Input rows | 2,271,937 in 13 batches (1 backfill through 2026-09-06 + 12 weekly batches) |
| Clean events | 2,184,547 (complaint × cited component) |
| Quarantined | 87,390: non-vehicle 72,653, in-batch duplicates 14,583, hard errors 168 |
| Runtime | 10.3 min end to end on a laptop (silver backfill 7.5 min) |
| Flag rule | weekly cell (make × model × model year × component group), z ≥ 3 against a trailing 8-week baseline, ≥ 5 complaints |

Source: [`pipeline_stats.md`](results/pipeline_stats.md).

For drill-downs, complaints are counted once per ODINO and tagged with
case-insensitive keyword patterns on the complaint text (patterns are listed in
`run_all.sh`).

## 2. Back-test: Jeep Wrangler OTA update, October 2025

Jeep pushed a telematics over-the-air update to Wrangler 4xe vehicles on Friday
2025-10-10. Some vehicles lost drive power, and Stellantis later recalled
24,000+ MY2023–25 Wrangler 4xe (NHTSA 25V-710).

| Week received | Complaints | Mention "update" |
|---|---|---|
| 5 weeks before (Sep 1 – Oct 5) | 14–26 per week | 0–1 |
| **2025-10-06** | **190** | **147 (77%)** |
| 2025-10-13 | 127 | 64 (50%) |
| 2025-10-20 | 26 | 8 |

- The 147 update complaints arrived 2025-10-10 (5), **10-11 (105)** and 10-12 (37),
  a median of 1 day after the failure. 143 of 147 are MY2024.
- The week produced 10 flagged cells. The largest was ENGINE for MY2024 (122 complaints,
  baseline 0.12, z = 121.9). Owners filed the same event under 8 different
  component groups.

The detector works for acute events: the signal was in the gold table as soon as
that week's batch landed. Sources: [`jeep_wrangler_2025_ota.md`](results/jeep_wrangler_2025_ota.md),
[`signal_events_2025_10_06.md`](results/signal_events_2025_10_06.md).

## 3. Priority 1: Honda/Acura auto start-stop does not restart (MY2024–2026)

### What the weekly detector showed

In the latest 12 weeks, the largest cross-model event was Honda in the week of
2026-11-16: 11 flagged cells across CR-V, Odyssey, Passport, Pilot and Ridgeline,
plus 2 for the Acura MDX ([`signal_events_recent.md`](results/signal_events_recent.md)).

Reading the complaint text shows a single shared symptom: the engine shuts off at a
stop and does not restart when the brake is released.

| Honda + Acura complaints | Total | Start-stop no-restart | Share |
|---|---|---|---|
| 18 weeks before (Jul 13 – Nov 9) | 176–226 per week | 18–37 per week | 8.4–18.7% |
| **Week of 2026-11-16** | **310** | **109** | **35.2%** |

Within those 109 complaints:

- Odyssey 42, Pilot 22, MDX 22, Ridgeline 14, Passport 7.
- MY2025 54, MY2026 14, MY2024 17: **85 of 109 are MY2024–2026**.
- Odyssey VIN patterns `5FNRL6H6/8/9` account for 38.
- No crash or injury was reported.

Source: [`honda_start_stop_2026.md`](results/honda_start_stop_2026.md).

### The spike was a reaction; the trend started much earlier

NHTSA opened EA26007 on 2026-11-13, covering about 1.03 million 2024–2026 Odyssey,
Passport, Ridgeline, Pilot and Acura MDX vehicles. Our spike arrived on
Nov 16–19, *after* the investigation became public, so the weekly flag was not an
early warning.

A monthly view restricted to that population (MY2024+ of the five models) shows the
real shape:

| Received | Complaints | Start-stop no-restart | Share |
|---|---|---|---|
| 2024 (monthly) | 3–15 | 0–1 | ~0% |
| Jul 2025 | 33 | 5 | 15% |
| Sep 2025 | 53 | 13 | 25% |
| Mar 2026 | 63 | 26 | 41% |
| Jun 2026 | 102 | 51 | 50% |
| Oct 2026 | 191 | 100 | 52% |
| Nov 2026 | 256 | 141 | 55% |

Source: [`honda_start_stop_monthly.md`](results/honda_start_stop_monthly.md).

Over the 97 weeks before the investigation, the weekly detector raised only
**9 flags for this population, in 7 separate model-weeks, none larger than 14 complaints**.
They were spread across Odyssey, Ridgeline and MDX and across the ENGINE and
ELECTRICAL SYSTEM groups, so none looked important on its own
([`honda_flags_before_ea26007.md`](results/honda_flags_before_ea26007.md)).

**Keyword check:** a random sample of 20 matched complaints from Jul–Dec 2025
(seed 1, command in `run_all.sh`), read by hand: 20 of 20 describe an auto
start-stop restart failure.

**Is it just more cars on the road?** The MY2024–2026 fleet grows every month, so raw
counts would rise anyway. The *share* of these vehicles' complaints that describe
this symptom rose from about 0% to 55%, and fleet growth does not explain that.

### What I would check first

1. **Build date and plant for the MY2025 Odyssey.** It is the largest group. Use full
   VINs from warranty or telematics data; the public file stops at 11 characters.
   Does the failure rate step up at a production date? That would point to a part or
   calibration change.
2. **Repair history.** Look at dealer and warranty records for 12V battery, battery
   sensor, starter and engine-control reflash on these VINs. Repeat repairs on the
   same vehicle would mean the standard fix is not working. NHTSA notes that the
   newer vehicles "respond differently to repairs" than the older population in
   EA25004.
3. **Effect of Honda's service bulletin 26-090 (2026-10-30).** Track complaints from
   vehicles that already received it ("after the update/repair") from now on.

## 4. Priority 2: Jeep Wrangler 4xe after the recall 68C remedy (September 2026)

Recall 68C (NHTSA 25V-741) covers the high-voltage battery in Wrangler 4xe and
Grand Cherokee 4xe plug-in hybrids, about 320,000 vehicles (cell separator damage,
fire risk). According to trade and owner-forum reports, a remedy reached dealers
from about December 2025.

| Jeep Wrangler | Complaints | Mention "68C" |
|---|---|---|
| 10 weeks before (Jul 6 – Sep 7) | 17–37 per week | 1–4 |
| **Week of 2026-09-14** | **86** | **50 (58%)** |
| Nov 2026 weeks | 15–19 | 1–3 |

The pattern looks like a reporting push rather than a new failure:

- **Received dates cluster on one day:** 23 of the 50 arrived on 2026-09-18, the
  date listed on an owner video telling 4xe owners how to report post-68C problems.
- **Old failures:** the median report lag is 90 days, with failure dates spread
  from October 2025 onward. In the Honda burst, by contrast, 66 of 107 dated
  failures happened in October–November 2026.
- **It faded:** 68C mentions went back to 1–3 a week by November.

The concern is still worth tracking. The complaint texts I read describe changed
drivability after the remedy (the gas engine starting in electric mode, lag in
power delivery), and the remedy is being applied to about 320,000 vehicles. Next steps:
compare the remedy calibration against the pre-remedy behaviour, and watch whether
post-remedy complaints settle above their old level.

Source: [`jeep_wrangler_2026_68c.md`](results/jeep_wrangler_2026_68c.md).

## 5. Priority ranking

| # | Signal | Why this rank | First check |
|---|---|---|---|
| 1 | Honda/Acura start-stop no-restart, MY2024–26 | Growing for 14 months; 141 complaints in Nov 2026; stalls at intersections; open federal analysis | Build-date and plant split; repeat repairs; TSB 26-090 effect |
| 2 | Jeep Wrangler 4xe after 68C remedy | One-week reporting push that then decayed; the remedy affects ~320k vehicles | Remedy calibration; post-remedy complaint rate |
| 3 | Ford Edge MY2016–2019 engine, week of 2026-09-07 | 3 flagged cells, z up to 11.8; not investigated yet | Same drill-down as above |

## 6. What this changes in the pipeline

| Observation | Change |
|---|---|
| One event appears as many flagged cells (Jeep OTA: 10 cells in 8 component groups) | Promote the grouping in `signal_events.py` to a gold table: one row per event |
| A slow cross-model trend was split into 9 small flags over 97 weeks (Honda) | Add **symptom tags** from complaint text as a gold dimension (keyword rules now, a classifier later), and a **long-window trend test** at platform level (trailing 13 weeks vs. the same population a year earlier, or CUSUM) |
| Reporting pushes look like failure spikes (Jeep 68C) | Add a burst score per flag: report-lag median and the share of complaints arriving on a single day |
| Counts rise with fleet size | Join production volumes by model year (proposal §4.1) and report per-100k rates |

## 7. Limitations

- Complaints are self-reported and are not failure rates. With no denominator yet,
  compare shapes and shares, not levels across models.
- VINs are truncated to 11 characters, so individual vehicles and build dates cannot be resolved.
- Keyword tags were checked on one 20-complaint sample; precision for the other
  patterns has not been measured.
- Update, recall and investigation dates come from news and NHTSA summaries, not
  from this dataset.

## Reproduce

```bash
make download && make split RAW=data/raw/FLAT_CMPL.txt CUTOFF=2026-09-06 WEEKS=12
python -m vrp.cli replay --input-dir data/batches
make analysis          # regenerates docs/results/*.md
```

Results depend on the NHTSA file's download date; this report used the file
downloaded on 2026-12-03.

## Sources

- Jeep OTA update and recall 25V-710: [Cars.com](https://www.cars.com/articles/jeep-software-update-causes-major-powertrain-glitches-in-wrangler-4xe-suvs-517351/), [Cars.com recall](https://www.cars.com/articles/24000-plus-jeep-wrangler-4xe-phevs-recalled-for-software-update-issue-517818/), [CarCody](https://carcody.com/jeep-wrangler-4xe-ota-update-left-some-vehicles-undriveable-recall-25v710-explained/)
- Honda EA26007 and TSB 26-090: [NHTSA EA26007 resume](https://static.nhtsa.gov/odi/inv/2026/INOA-EA26007-36415.pdf), [Motor1](https://www.motor1.com/news/816059/nhtsa-honda-acura-stall-investigation/), [The Auto Wire](https://theautowire.com/2026/11/18/hondas-stop-start-problem-reaches-2024-2026-pilot-odyssey-and-mdx/), [GSM Global](https://gsmglobalnews.com/article/d20261127-ncw27a-autostopstart.html), [NHTSA EA25004 resume](https://static.nhtsa.gov/odi/inv/2025/INOA-EA25004-10033.pdf)
- Jeep recall 68C / 25V-741: [NHTSA Part 573 report](https://static.nhtsa.gov/odi/rcl/2025/RCLRPT-25V741-6856.pdf), [Mopar Insiders](https://moparinsiders.com/inside-jeeps-68c-recall-what-4xe-owners-really-need-to-know/), [JL Wrangler Forums](https://www.jlwranglerforums.com/forum/threads/safety-recall-68c-25v-741-fix-available-for-high-voltage-battery-in-4xe-phev.161162/), [owner video, 2026-09-18](https://www.youtube.com/watch?v=bZdt5KVTJow)
