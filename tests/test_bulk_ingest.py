"""CSV / TSV ingestion: messy files, types, limits (no database needed)."""
import csv
import io

import pytest

from pipelines.ingestion import bulk, storage
from pipelines.ingestion.ingest import IngestionError, prepare_dataframe, read_file

SCHEMA = "p_0123456789ab"


@pytest.fixture
def ingest(tmp_path, monkeypatch):
    """ingest(content) → (result, columns by name, rows as sent to Postgres)."""
    sent = {}

    class Copy:
        def __init__(self):
            self.data = b""

        def write(self, chunk):
            self.data += chunk

    def fake_load(schema, profile, feed, options=""):
        copy = Copy()
        feed(copy)
        sent["rows"] = list(csv.reader(io.StringIO(copy.data.decode(), newline="")))

    monkeypatch.setattr(bulk, "load_table", fake_load)

    def run(content, file_type="csv"):
        work = tmp_path / "work"
        work.mkdir()
        path = work / f"upload.{file_type}"
        path.write_bytes(content if isinstance(content, bytes) else content.encode())
        result = bulk.ingest_delimited(SCHEMA, path, file_type)
        return result, {c["name"]: c for c in result["columns"]}, sent["rows"]

    return run


def column(values, name="v"):
    """A two-column CSV, so that blank values don't make blank lines."""
    out = io.StringIO()
    csv.writer(out).writerows([["k", name]] + [[f"row {i}", v] for i, v in enumerate(values)])
    return out.getvalue()


@pytest.mark.parametrize("values, dtype, stored", [
    (["1", "20", "300"], "integer", ["1", "20", "300"]),
    (["$1,234.50", "(45)", "7"], "float", ["1234.5", "-45.0", "7.0"]),
    (["10%", "25%", "50%"], "float", ["0.1", "0.25", "0.5"]),
    (["Yes", "no", "YES"], "boolean", ["true", "false", "true"]),
    (["02134", "10001", "90210"], "text", ["02134", "10001", "90210"]),
    (["  padded ", "ab", "a0u"], "text", ["padded", "ab", "a0u"]),
    (["inf", "1", "2"], "text", ["inf", "1", "2"]),
    (["12:30", "13:45", "14:00"], "text", ["12:30", "13:45", "14:00"]),
    (["2024-01-31", "2024-02-29", "2024-03-01"], "date", ["2024-01-31", "2024-02-29", "2024-03-01"]),
    (["Jan 5, 2024", "March 7, 2024"], "date", ["2024-01-05", "2024-03-07"]),
    (["1/2/20", "12/31/20"], "date", ["2020-01-02", "2020-12-31"]),
    (["12/31/2015 11:59:45 PM", "01/01/2016 12:55:15 AM"], "datetime",
     ["2015-12-31 23:59:45", "2016-01-01 00:55:15"]),
    (["2024-01-01T00:30:00+02:00", "2024-01-01T10:00:00Z"], "datetime",
     ["2023-12-31 22:30:00", "2024-01-01 10:00:00"]),
])
def test_types(ingest, values, dtype, stored):
    _, cols, rows = ingest(column(values))
    assert cols["v"]["dtype"] == dtype
    assert [r[1] for r in rows] == stored


def test_day_first_dates_use_one_order_for_the_whole_column(ingest):
    _, cols, rows = ingest(column(["05/01/2024", "13/01/2024", "06/02/2024"]))
    assert cols["v"]["dtype"] == "date"
    assert [r[1] for r in rows] == ["2024-01-05", "2024-01-13", "2024-02-06"]


def test_blank_values_become_null_and_bad_values_are_counted(ingest):
    _, cols, rows = ingest(column(["N/A", "", "oops"] + ["5"] * 97))
    assert cols["v"]["dtype"] == "integer"
    assert cols["v"]["null_count"] == 3
    assert cols["v"]["invalid_count"] == 1
    assert [r[1] for r in rows[:4]] == ["", "", "", "5"]


def test_guess_from_sample_is_checked_on_every_row(ingest, monkeypatch):
    monkeypatch.setattr(bulk, "SAMPLE_ROWS", 150)
    values = ["7"] * 5000 + ["word"] * 400
    _, cols, rows = ingest(column(values))
    assert cols["v"]["dtype"] == "text"  # 7% aren't numbers
    assert rows[-1][1] == "word"


@pytest.mark.parametrize("content, file_type", [
    ("a;b\n1,5;x\n2,5;y\n", "csv"),
    ("a\tb\n1\tx\n2\ty\n", "tsv"),
    ("a|b\n1|x\n2|y\n", "csv"),
    ("\n\na,b\n1,x\n\n2,y\n", "csv"),
    (b"\xef\xbb\xbfa,b\r\n1,x\r\n2,y\r\n", "csv"),
])
def test_delimiters_blank_lines_and_bom(ingest, content, file_type):
    result, cols, rows = ingest(content, file_type)
    assert list(cols) == ["a", "b"]
    assert result["row_count"] == 2
    assert [r[1] for r in rows] == ["x", "y"]


def test_latin1_quoted_newlines_and_nul(ingest):
    _, _, rows = ingest("name,note\ncafé,\"line 1\nline 2, \"\"quoted\"\"\"\nb\x00c,\\.\n".encode("latin-1"))
    assert rows == [["café", 'line 1\nline 2, "quoted"'], ["bc", "\\."]]


def test_messy_headers(ingest):
    _, cols, _ = ingest("Name,name,,Total Sales ($)\na,b,c,1\nd,e,f,2\n")
    assert list(cols) == ["name", "name_1", "column_3", "total_sales"]
    assert cols["column_3"]["original_name"] == "column_3"
    assert cols["total_sales"]["original_name"] == "Total Sales ($)"


def test_short_rows_are_padded(ingest):
    _, _, rows = ingest('a,b,c\n1,2,3\n4,5\n')
    assert rows[1] == ["4", "5", ""]


def test_stray_quotes_are_tolerated(ingest):
    _, _, rows = ingest('a,b\n"x" y,1\n5" pipe,2\nz,3\n')
    assert [r[1] for r in rows] == ["1", "2", "3"]


def test_too_many_values_names_the_line(ingest):
    with pytest.raises(IngestionError, match="expected 3 columns on line 3 but found 4"):
        ingest("a,b,c\n1,2,3\n4,5,6,7\n")


@pytest.mark.parametrize("content, message", [("\n \n", "empty"), ("a,b\n", "No data rows"), ("a,b\n,\n", "No data rows")])
def test_files_without_data(ingest, content, message):
    with pytest.raises(IngestionError, match=message):
        ingest(content)


def test_same_profile_as_the_in_memory_path(ingest):
    content = open("samples/store_sales.csv", "rb").read()
    _, cols, _ = ingest(content)
    _, expected = prepare_dataframe(read_file(content, "store_sales.csv"))
    for e in expected:
        for key in ("dtype", "semantic", "null_count", "distinct_count", "min", "max", "unit_hint", "is_percent"):
            assert cols[e["name"]].get(key) == e.get(key), (e["name"], key)


def test_in_memory_path_stores_blanks_as_null_not_nan():
    _, profile = prepare_dataframe(read_file(b"a,b\nx,1\n,2\ny,3\n", "f.csv"))
    assert profile[0]["null_count"] == 1
    assert "nan" not in profile[0]["sample_values"]


# --- files on disk ----------------------------------------------------------
@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "STORAGE_DIR", tmp_path)
    monkeypatch.setattr(storage, "MAX_UPLOAD_MB", 2)
    monkeypatch.setattr(storage, "MAX_SPREADSHEET_MB", 1)
    return tmp_path


def test_limits_depend_on_the_file_type(store):
    size = int(1.5 * storage.MB)
    storage.check_upload("data.csv", size)
    with pytest.raises(IngestionError, match="larger than 1 MB. Save it as CSV"):
        storage.check_upload("data.xlsx", size)
    with pytest.raises(IngestionError, match="larger than 2 MB"):
        storage.check_upload("data.csv", 3 * storage.MB)
    with pytest.raises(IngestionError, match="Unsupported"):
        storage.check_upload("data.pdf", 10)


def test_oversized_upload_leaves_nothing_behind(store):
    with pytest.raises(IngestionError):
        storage.save_upload(SCHEMA, io.BytesIO(b"x" * (3 * storage.MB)), "data.csv")
    assert not list(store.glob("p_*/incoming-*"))


def test_new_raw_copy_replaces_the_old_one(store):
    first = storage.save_upload(SCHEMA, io.BytesIO(b"1"), "a.json")
    storage.keep_raw(SCHEMA, first)
    second = storage.save_upload(SCHEMA, io.BytesIO(b"2"), "../../b.XLSX")
    storage.keep_raw(SCHEMA, second)
    assert [p.name for p in (store / SCHEMA).glob("raw.*")] == ["raw.xlsx"]
