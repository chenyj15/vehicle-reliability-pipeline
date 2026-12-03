"""Synthetic batches in the real FLAT_CMPL layout, with known defects and a known signal.

Used for demos, CI smoke tests and the end-to-end test. Deterministic for a given seed.

What is in it
- One backfill batch (12 received weeks) and three weekly batches.
- An injected signal: MERIDIAN VOLT MY2023 battery complaints (mostly plant 'C')
  ramp up in the last two weeks. The pipeline should flag it.
- Dirty rows in every batch: exact duplicates, missing ODINO / component,
  unparseable and future received dates, failure after received date, model year
  9999, non-vehicle (tire) rows and a missing product type.
- One complaint re-delivered unchanged in a later batch (must be counted once).
- Optionally a "broken" batch that was exported comma-delimited by mistake; it
  must trip the quality gate.

All makes, models and people are fictional.
"""

from __future__ import annotations

import math
import random
from datetime import date, timedelta
from pathlib import Path

from vrp.schema import RAW_COLUMNS

BACKFILL_START = date(2025, 10, 6)  # Monday
BACKFILL_WEEKS = 12
WEEKLY_STARTS = [date(2025, 12, 29), date(2026, 1, 5), date(2026, 1, 12)]
BACKFILL_ID = "2025-12-28-backfill"  # sorts before the weekly batch ids
WEEKLY_RATE = 110

VEHICLES = [  # make, model, manufacturer, WMI, model years
    ("NORTHWIND", "TERRA", "NORTHWIND MOTOR CO.", "5NW", (2021, 2022, 2023, 2024)),
    ("NORTHWIND", "BREEZE", "NORTHWIND MOTOR CO.", "5NW", (2022, 2023, 2024)),
    ("MERIDIAN", "ARC", "MERIDIAN AUTOMOTIVE LLC", "3MR", (2021, 2022, 2023)),
    ("MERIDIAN", "VOLT", "MERIDIAN AUTOMOTIVE LLC", "3MR", (2022, 2023, 2024)),
    ("SUMMIT", "PEAK", "SUMMIT VEHICLES INC.", "1SM", (2021, 2022, 2023, 2024)),
]
COMPONENTS = [  # NHTSA-style "GROUP:SUBCOMPONENT", relative weight
    ("ELECTRICAL SYSTEM:12V/24V/48V BATTERY", 6),
    ("ELECTRICAL SYSTEM:WIRING", 4),
    ("POWER TRAIN:AUTOMATIC TRANSMISSION", 8),
    ("ENGINE AND ENGINE COOLING:ENGINE", 8),
    ("SERVICE BRAKES, HYDRAULIC:FOUNDATION COMPONENTS", 6),
    ("STEERING:ELECTRIC POWER ASSIST SYSTEM", 5),
    ("AIR BAGS:FRONTAL", 3),
    ("FORWARD COLLISION AVOIDANCE:AUTOMATIC EMERGENCY BRAKING", 5),
    ("STRUCTURE:BODY", 3),
    ("VISIBILITY/WIPER", 2),
    ("UNKNOWN OR OTHER", 4),
]
SIGNAL = {
    "vehicle": ("MERIDIAN", "VOLT"),
    "model_year": 2023,
    "extra_by_week": {date(2026, 1, 5): 6, date(2026, 1, 12): 24},
}
YEAR_CODE = {2021: "M", 2022: "N", 2023: "P", 2024: "R"}
STATES = ["IL", "CA", "TX", "MI", "OH", "NY", "FL", "WA", "GA", "PA"]
TEXT = [
    "VEHICLE LOST POWER WHILE DRIVING ON HIGHWAY.",
    "WARNING LIGHT CAME ON AND DEALER COULD NOT DUPLICATE.",
    "INTERMITTENT ISSUE, WORSE IN COLD WEATHER.",
    "DEALER REPLACED PART, PROBLEM RETURNED AFTER TWO WEEKS.",
    "NO START CONDITION IN THE MORNING.",
]


def _fmt(d: date) -> str:
    return d.strftime("%Y%m%d")


class _Generator:
    def __init__(self, seed: int):
        self.rng = random.Random(seed)
        self.next_odino = 11_600_000
        self.next_cmplid = 2_000_000

    def poisson(self, lam: float) -> int:
        if lam > 30:
            return max(0, round(self.rng.gauss(lam, math.sqrt(lam))))
        limit, k, p = math.exp(-lam), 0, 1.0
        while True:
            p *= self.rng.random()
            if p <= limit:
                return k
            k += 1

    def _components(self) -> list[str]:
        names = [c for c, _ in COMPONENTS]
        weights = [w for _, w in COMPONENTS]
        first = self.rng.choices(names, weights)[0]
        if self.rng.random() < 0.2:
            second = self.rng.choices(names, weights)[0]
            if second != first:
                return [first, second]
        return [first]

    def complaint(
        self,
        received: date,
        vehicle: tuple | None = None,
        model_year: int | None = None,
        components: list[str] | None = None,
        plant: str | None = None,
    ) -> list[dict]:
        rng = self.rng
        if vehicle is None:
            vehicle = rng.choice(VEHICLES)
        else:
            vehicle = next(v for v in VEHICLES if (v[0], v[1]) == tuple(vehicle))
        make, model, mfr, wmi, years = vehicle
        model_year = model_year or rng.choice(years)
        plant = plant or rng.choice("ABC")
        vin11 = f"{wmi}{rng.choice('ABCDEFGH')}{rng.randint(1000, 9999)}{rng.randint(0, 9)}{YEAR_CODE[model_year]}{plant}"
        lag = min(int(rng.expovariate(1 / 45)), 600)
        fail = max(received - timedelta(days=lag), date(model_year - 1, 7, 1))
        odino = str(self.next_odino)
        self.next_odino += 1
        rows = []
        for comp in components or self._components():
            self.next_cmplid += 1
            rows.append({
                "cmplid": str(self.next_cmplid),
                "odino": odino,
                "mfr_name": mfr,
                "maketxt": make,
                "modeltxt": model,
                "yeartxt": str(model_year),
                "crash": "Y" if rng.random() < 0.04 else "N",
                "faildate": _fmt(fail),
                "fire": "Y" if rng.random() < 0.01 else "N",
                "injured": "1" if rng.random() < 0.03 else "0",
                "deaths": "0",
                "compdesc": comp,
                "city": "SPRINGFIELD",
                "state": rng.choice(STATES),
                "vin": vin11,
                "datea": _fmt(received + timedelta(days=rng.randint(0, 3))),
                "ldate": _fmt(received),
                "miles": str(rng.randint(500, 60_000)),
                "occurences": "1",
                "cdescr": rng.choice(TEXT),
                "cmpl_type": "IVOQ",
                "prod_type": "V",
            })
        return rows

    def week(self, week_start: date, rate: float = WEEKLY_RATE) -> list[dict]:
        rows = []
        for _ in range(self.poisson(rate)):
            rows += self.complaint(week_start + timedelta(days=self.rng.randint(0, 6)))
        extra = SIGNAL["extra_by_week"].get(week_start, 0)
        for _ in range(extra):
            comps = ["ELECTRICAL SYSTEM:12V/24V/48V BATTERY"]
            if self.rng.random() < 0.3:
                comps.append("ELECTRICAL SYSTEM:WIRING")
            rows += self.complaint(
                week_start + timedelta(days=self.rng.randint(0, 6)),
                vehicle=SIGNAL["vehicle"],
                model_year=SIGNAL["model_year"],
                components=comps,
                plant="C" if self.rng.random() < 0.8 else None,
            )
        return rows

    def dirty_rows(self, clean: list[dict], week_start: date) -> list[dict]:
        rng, day = self.rng, week_start + timedelta(days=2)
        out = [dict(r) for r in rng.sample(clean, 3)]  # exact duplicates

        def fresh(**overrides) -> dict:
            row = self.complaint(day, components=["POWER TRAIN:AUTOMATIC TRANSMISSION"])[0]
            row.update(overrides)
            return row

        out += [
            fresh(odino=""),                                   # MISSING_ODINO
            fresh(compdesc="  "),                              # MISSING_COMPONENT
            fresh(ldate="20251345"),                           # INVALID_RECEIVED_DATE
            fresh(ldate="2025-12-01"),                         # INVALID_RECEIVED_DATE
            fresh(ldate="20991231"),                           # FUTURE_RECEIVED_DATE
            fresh(prod_type=""),                               # MISSING_PROD_TYPE
            fresh(faildate=_fmt(day + timedelta(days=10))),    # soft: FAIL_AFTER_RECEIVED
            fresh(faildate=_fmt(day + timedelta(days=30))),    # soft: FAIL_AFTER_RECEIVED
            fresh(yeartxt="9999"),                             # soft: INVALID_MODEL_YEAR
            fresh(yeartxt="9999"),                             # soft: INVALID_MODEL_YEAR
            fresh(miles="-1"),                                 # soft: INVALID_MILES
        ]
        for _ in range(3):                                     # NOT_VEHICLE_RECORD (tires)
            out.append(fresh(prod_type="T", compdesc="TIRES:TREAD/BELT", yeartxt="", vin=""))
        return out


def _write_tsv(path: Path, rows: list[dict], sep: str = "\t") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="ISO-8859-1", newline="") as fh:
        for r in rows:
            fh.write(sep.join(r.get(c, "") for c in RAW_COLUMNS) + "\n")


def generate(out_dir: str, seed: int = 42) -> dict[str, str]:
    """Write the sample batches. Returns {batch_id: path}."""
    gen = _Generator(seed)
    out = Path(out_dir)
    written: dict[str, str] = {}

    clean: list[dict] = []
    for i in range(BACKFILL_WEEKS):
        clean += gen.week(BACKFILL_START + timedelta(weeks=i))
    backfill = clean + gen.dirty_rows(clean, BACKFILL_START)
    gen.rng.shuffle(backfill)
    path = out / f"{BACKFILL_ID}.tsv"
    _write_tsv(path, backfill)
    written[BACKFILL_ID] = str(path)

    redelivered = clean[0]
    for i, start in enumerate(WEEKLY_STARTS):
        rows = gen.week(start)
        rows += gen.dirty_rows(rows, start)
        if i == 0:
            rows.append(dict(redelivered))  # same complaint delivered again
        gen.rng.shuffle(rows)
        batch_id = start.isoformat()
        path = out / f"{batch_id}.tsv"
        _write_tsv(path, rows)
        written[batch_id] = str(path)
    return written


def generate_broken(out_dir: str, seed: int = 7) -> str:
    """A batch exported comma-delimited by mistake (upstream format change)."""
    gen = _Generator(seed)
    start = date(2026, 1, 19)
    path = Path(out_dir) / f"{start.isoformat()}.tsv"
    _write_tsv(path, gen.week(start, rate=40), sep=",")
    return str(path)
