from helpers import raw_row, write_batch

from vrp import bronze
from vrp.schema import RAW_COLUMNS, RAW_SCHEMA


def test_schema_is_explicit_and_all_strings():
    assert len(RAW_COLUMNS) == 51
    assert len(set(RAW_COLUMNS)) == 51
    assert {f.dataType.simpleString() for f in RAW_SCHEMA.fields} == {"string"}
    # Spot-check positions against the NHTSA layout (1-based field numbers 2, 8, 12, 15, 17, 18).
    assert [RAW_COLUMNS.index(c) + 1 for c in ("odino", "faildate", "compdesc", "vin", "ldate", "miles")] == [
        2, 8, 12, 15, 17, 18,
    ]


def test_reads_older_49_column_layout(spark, tmp_path):
    path = write_batch(tmp_path / "b.tsv", [raw_row(odino="123")], n_columns=49)
    row = bronze.read_raw(spark, path).collect()[0]
    assert row["odino"] == "123"
    assert row["state_of_incident"] is None and row["vehicle_operator"] is None


def test_quotes_in_free_text_do_not_shift_fields(spark, tmp_path):
    text = 'DRIVER SAID "IT JUST DIED", THEN IT WAS TOWED'
    path = write_batch(tmp_path / "b.tsv", [raw_row(cdescr=text)])
    row = bronze.read_raw(spark, path).collect()[0]
    assert row["cdescr"] == text
    assert row["prod_type"] == "V"


def test_bronze_adds_lineage_and_rerun_replaces_partition(spark, cfg, tmp_path):
    path = write_batch(tmp_path / "b1.tsv", [raw_row(), raw_row()])
    bronze.ingest(spark, cfg, path, "b1")
    df = bronze.ingest(spark, cfg, path, "b1")
    assert df.count() == 2
    assert {"raw_row_hash", "source_file", "ingest_ts", "batch_id"} <= set(df.columns)
    assert df.first()["source_file"].endswith("b1.tsv")
