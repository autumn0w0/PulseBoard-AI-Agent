"""Data quality report and load history (no database needed)."""
from pipelines.ingestion import bulk
from pipelines.ingestion.history import column_changes
from pipelines.ingestion.ingest import prepare_dataframe, read_file
from pipelines.ingestion.quality import build_report


def col(name, nulls=0, distinct=50, **extra):
    return {"name": name, "original_name": name.title(), "dtype": "text", "null_count": nulls, "distinct_count": distinct, **extra}


def kinds(report):
    return {i["kind"]: i for i in report["issues"]}


def test_clean_data_has_no_issues():
    report = build_report([col("a"), col("b", nulls=1)], 100, raw_rows=100, duplicate_rows=0)
    assert report["issues"] == []
    assert report["summary"]["filled_share"] == 0.995


def test_each_kind_of_issue():
    report = build_report([
        col("amount", nulls=3, dtype="float", invalid_count=2, invalid_samples=["oops", "x"]),
        col("borough", top_values=[{"value": "Bronx", "count": 60}, {"value": "Unspecified", "count": 40}]),
        col("notes", nulls=80), col("city", nulls=10),
        col("agency", distinct=1, sample_values=["NYPD"]),
    ], 100, raw_rows=104, duplicate_rows=7)
    k = kinds(report)
    assert list(k) == ["invalid", "duplicate_rows", "placeholder", "mostly_empty", "some_empty", "constant", "blank_rows"]
    assert k["invalid"]["columns"][0] | {} == {"name": "amount", "original_name": "Amount", "count": 2, "share": 0.02,
                                               "dtype": "float", "examples": ["oops", "x"]}
    assert k["duplicate_rows"]["count"] == 7 and k["blank_rows"]["count"] == 4
    assert k["placeholder"]["columns"][0]["examples"] == ["Unspecified"]
    assert [c["name"] for c in k["mostly_empty"]["columns"]] == ["notes"]
    assert [c["name"] for c in k["some_empty"]["columns"]] == ["city"]
    assert k["constant"]["columns"][0]["examples"] == ["NYPD"]


def test_older_data_without_a_load_record():
    report = build_report([col("a")], 10)
    assert report["summary"]["duplicate_rows"] is None and report["issues"] == []


CONTENT = "id,amount,day\n" + "".join(f"{i},{i * 1.5},2024-01-{i % 28 + 1:02d}\n" for i in range(97)) + \
    "1,1.5,2024-01-02\n200,oops,2024-01-05\n201,3,someday 9\n,,\n"


def test_both_paths_find_the_same_problems(tmp_path, monkeypatch):
    monkeypatch.setattr(bulk, "load_table", lambda schema, profile, feed, options="": None)
    path = tmp_path / "upload.csv"
    path.write_text(CONTENT)
    big = bulk.ingest_delimited("p_0123456789ab", path, "csv")
    assert (big["row_count"], big["raw_rows"], big["duplicate_rows"]) == (100, 101, 1)

    df, profile = prepare_dataframe(read_file(CONTENT.replace("\n,,\n", "\n").encode(), "f.csv"))
    assert int(df.duplicated().sum()) == 1
    for columns in (big["columns"], profile):
        bad = {c["name"]: c["invalid_samples"] for c in columns if c.get("invalid_count")}
        assert bad == {"amount": ["oops"], "day": ["someday 9"]}


def test_column_changes():
    a = {"name": "a", "original_name": "A", "dtype": "integer"}
    b = {"name": "b", "original_name": "B", "dtype": "text"}
    c = {"name": "c", "original_name": "C", "dtype": "date"}
    assert column_changes([a, b], [{**a, "dtype": "float"}, c]) == {
        "added": ["C"], "removed": ["B"], "retyped": ["A: integer → float"]}
