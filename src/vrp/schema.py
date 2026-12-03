"""Explicit schema for NHTSA ODI complaint flat files (FLAT_CMPL).

Layout reference: https://static.nhtsa.gov/odi/ffdd/cmpl/CMPL.txt
The file is tab-delimited, has no header and is not quoted.

Bronze reads every field as a string so nothing is silently coerced or dropped;
typing and validation happen in silver, where failures are visible.

Notes on the source that drive the design:
- One row per *component* a complaint cites, so ODINO repeats across rows.
- CMPLID is an internal sequence that NHTSA says can change between releases,
  so it is never used as a key.
- VIN is truncated to 11 characters: it identifies a make/model/year/plant
  pattern, not an individual vehicle.
"""

from pyspark.sql.types import StringType, StructField, StructType

RAW_COLUMNS: list[str] = [
    "cmplid",            # 1  internal sequence number (unstable across releases)
    "odino",             # 2  NHTSA reference number; repeats once per cited component
    "mfr_name",          # 3
    "maketxt",           # 4
    "modeltxt",          # 5
    "yeartxt",           # 6  model year; 9999 = unknown
    "crash",             # 7  Y/N
    "faildate",          # 8  YYYYMMDD
    "fire",              # 9  Y/N
    "injured",           # 10
    "deaths",            # 11
    "compdesc",          # 12 "GROUP:SUBCOMPONENT"
    "city",              # 13
    "state",             # 14
    "vin",               # 15 first 11 characters only
    "datea",             # 16 date added to file, YYYYMMDD
    "ldate",             # 17 date complaint received, YYYYMMDD
    "miles",             # 18 mileage at failure
    "occurences",        # 19 (sic)
    "cdescr",            # 20 free-text description
    "cmpl_type",         # 21
    "police_rpt_yn",     # 22
    "purch_dt",          # 23
    "orig_owner_yn",     # 24
    "anti_brakes_yn",    # 25
    "cruise_cont_yn",    # 26
    "num_cyls",          # 27
    "drive_train",       # 28
    "fuel_sys",          # 29
    "fuel_type",         # 30
    "trans_type",        # 31
    "veh_speed",         # 32
    "dot",               # 33
    "tire_size",         # 34
    "loc_of_tire",       # 35
    "tire_fail_type",    # 36
    "orig_equip_yn",     # 37
    "manuf_dt",          # 38
    "seat_type",         # 39
    "restraint_type",    # 40
    "dealer_name",       # 41
    "dealer_tel",        # 42
    "dealer_city",       # 43
    "dealer_state",      # 44
    "dealer_zip",        # 45
    "prod_type",         # 46 V=vehicle, T=tire, E=equipment, C=child seat
    "repaired_yn",       # 47
    "medical_attn",      # 48
    "vehicles_towed_yn", # 49
    # Fields 50-51 were added to the layout on 2026-04-30. Verify the exact
    # names against the current CMPL.txt. Files with only 49 fields still parse:
    # Spark fills missing trailing fields with null.
    "state_of_incident", # 50
    "vehicle_operator",  # 51
]

RAW_SCHEMA = StructType([StructField(name, StringType(), True) for name in RAW_COLUMNS])
