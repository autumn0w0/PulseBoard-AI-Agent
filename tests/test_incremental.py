"""Adding and updating rows (no database needed)."""
import csv
import io

import pytest

from pipelines.ingestion import bulk
from pipelines.ingestion.ingest import IngestionError
from pipelines.ingestion.upload_job import _combined_name

SCHEMA = "p_0123456789ab"
JAN = "id,day,amount,city\n1,2024-01-05,10,Dubai\n2,2024-01-06,20,Doha\n3,2024-01-07,30,Muscat\n"


@pytest.fixture
def load(tmp_path, monkeypatch):
    """load(content, …) → result; keeps the raw copy for the next load. load.rows = rows sent to Postgres."""
    state = {}

    class Copy:
        def __init__(self):
            self.data = b""

        def write(self, chunk):
            self.data += chunk

    def fake_load(schema, profile, feed, options=""):
        copy = Copy()
        feed(copy)
        run.rows = list(csv.reader(io.StringIO(copy.data.decode(), newline="")))

    monkeypatch.setattr(bulk, "load_table", fake_load)

    def run(content, merge=False, key=None, file_type="csv"):
        work = tmp_path / f"work{len(list(tmp_path.iterdir()))}"
        work.mkdir()
        path = work / f"upload.{file_type}"
        path.write_bytes(content if isinstance(content, bytes) else content.encode())
        m = None
        if merge:
            old = state["result"]
            m = bulk.Merge(raw=old["raw"], columns=old["columns"], row_count=old["row_count"], key=key)
        result = bulk.ingest_delimited(SCHEMA, path, file_type, merge=m)
        state["result"] = result
        return result

    return run


def test_append_adds_rows_after_the_old_ones(load):
    load(JAN)
    result = load("city,id,day,amount\nRiyadh,4,2024-02-01,5.5\n,5,2024-02-02,1\n", merge=True)  # other column order
    assert (result["rows_added"], result["rows_updated"], result["row_count"]) == (2, 0, 5)
    assert [r[0] for r in load.rows] == ["1", "2", "3", "4", "5"]
    assert load.rows[3] == ["4", "2024-02-01", "5.5", "Riyadh"]
    assert {c["name"]: c["dtype"] for c in result["columns"]}["amount"] == "float"  # was integer


def test_append_with_a_new_and_a_missing_column(load):
    load(JAN)
    result = load("id,day,amount,channel\n4,2024-02-01,5,web\n", merge=True)
    assert [c["name"] for c in result["columns"]] == ["id", "day", "amount", "city", "channel"]
    assert load.rows[0][4] == "" and load.rows[3][3:] == ["", "web"]


def test_upsert_replaces_matching_rows(load):
    load(JAN)
    # id 2 twice: the last one wins; 3.0 is how Excel writes 3; 9 is new
    result = load("id,day,amount,city\n2,2024-01-06,21,Doha\n2,2024-01-06,22,Doha\n3.0,2024-01-07,33,Muscat\n9,2024-02-01,90,Doha\n",
                  merge=True, key="id")
    assert (result["rows_added"], result["rows_updated"], result["row_count"]) == (1, 2, 4)
    assert [(r[0], r[2]) for r in load.rows] == [("1", "10"), ("2", "22"), ("3", "33"), ("9", "90")]


def test_upsert_can_be_repeated(load):
    load(JAN)
    feb = "id,day,amount,city\n3,2024-01-07,31,Muscat\n4,2024-02-01,40,Doha\n"
    load(feb, merge=True, key="id")
    again = load(feb, merge=True, key="id")
    assert (again["rows_added"], again["rows_updated"], again["row_count"]) == (0, 2, 4)


@pytest.mark.parametrize("content, key, message", [
    ("x,y\n1,2\n", None, "doesn't match the current data"),
    ("id,day,amount\n1,2024-01-05,10\n", "id", "needs every column. Missing: city"),
    ("id,day,amount,city\n,2024-01-05,10,Doha\n", "id", "is empty in this file"),
    ("id,day,amount,city\n4,2024-01-05,lots,Doha\n5,2024-01-05,many,Doha\n", None, '"amount" holds numbers.*such as "lots"'),
    ("id,day,amount,city\n4,soon,1,Doha\n5,later,2,Doha\n", None, '"day" holds dates'),
])
def test_files_that_do_not_fit(load, content, key, message):
    load(JAN)
    with pytest.raises(IngestionError, match=message):
        load(content, merge=True, key=key)


def test_excel_into_csv_and_csv_into_excel(load, tmp_path):
    import pandas as pd

    def xlsx(rows):
        buf = io.BytesIO()
        pd.DataFrame(rows, columns=["id", "day", "amount", "city"]).to_excel(buf, index=False)
        return buf.getvalue()

    load(JAN)
    load(xlsx([[3, pd.Timestamp("2024-01-07"), 33, "Muscat"], [4, pd.Timestamp("2024-02-01"), None, "Doha"]]),
         merge=True, key="id", file_type="xlsx")
    assert load.rows[2:] == [["3", "2024-01-07", "33", "Muscat"], ["4", "2024-02-01", "", "Doha"]]

    # current data that came from Excel: its raw copy is the original workbook
    old = tmp_path / "raw.xlsx"
    old.write_bytes(xlsx([[1, pd.Timestamp("2024-01-05"), 10, "Dubai"]]))
    profile = [{"name": n, "original_name": n, "dtype": d, "semantic": s} for n, d, s in
               (("id", "integer", "id"), ("day", "date", "time"), ("amount", "integer", "measure"), ("city", "text", "category"))]
    work = tmp_path / "w"
    work.mkdir()
    (work / "upload.csv").write_text("id,day,amount,city\n2,2024-01-06,20,Doha\n")
    result = bulk.ingest_delimited(SCHEMA, work / "upload.csv", "csv", merge=bulk.Merge(old, profile, 1))
    assert (result["rows_added"], load.rows) == (1, [["1", "2024-01-05", "10", "Dubai"], ["2", "2024-01-06", "20", "Doha"]])
    assert old.exists()


def test_combined_file_names():
    assert _combined_name("orders.csv") == "orders.csv + 1 more"
    assert _combined_name("orders.csv + 1 more") == "orders.csv + 2 more"
