"""Copying a project to BigQuery (no database or Google account needed)."""
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from pipelines.warehouse import bigquery as bq

SCHEMA = "p_0123456789ab"


def col(name, dtype="text", distinct=10, semantic="category", nulls=0, **extra):
    return {"name": name, "original_name": name, "dtype": dtype, "distinct_count": distinct,
            "semantic": semantic, "null_count": nulls, **extra}


def test_table_names(monkeypatch):
    monkeypatch.setattr(bq, "GCP_PROJECT", "my-gcp")
    assert bq.table_id("Sales 2024!", SCHEMA) == "my-gcp.pulseboard.sales_2024_01234567"
    assert bq.table_id("مبيعات", SCHEMA) == "my-gcp.pulseboard.project_01234567"


def test_layout_uses_the_fullest_date_and_useful_filters():
    layout = bq.choose_layout([
        col("closed", "datetime", 900, "time", nulls=30), col("created", "datetime", 990, "time"),
        col("created_month", "integer", 12, "measure"),
        col("status", distinct=4, top_values=[{"value": "Closed", "count": 990}]),  # nearly all the same
        col("borough", distinct=6), col("type", distinct=24), col("notes", distinct=20, nulls=900),
        col("city", distinct=53, semantic="geo", geo_type="city"), col("amount", "float", 800, "measure"),
    ], 1000)
    assert layout == {"partition": {"column": "created", "month_column": "created_month_"}, "cluster": ["type", "borough"]}


def test_layout_without_dates_or_filters():
    assert bq.choose_layout([col("id", "integer", 1000, "id")], 1000) == {"partition": None, "cluster": []}


def test_checks_are_the_same_on_both_sides():
    columns = [col("order", "integer"), col("name"), col("ok", "boolean"), col("day", "date"), col("price", "float")]
    ours, theirs = bq.build_checks(columns, '"'), bq.build_checks(columns, "`")
    assert [a for a, _ in ours] == [b for b, _ in theirs]
    assert [a.replace('"', "`") for _, a in ours] == [b for _, b in theirs]  # reserved words such as "order" are quoted
    assert len(ours) == 1 + 5 * 2 + 1 + 1 + 1 + 2 + 2


def test_values_from_both_databases_compare_equal():
    when = datetime(2015, 1, 1, 0, 0, 50)
    assert bq._plain(when.replace(tzinfo=timezone.utc)) == when
    assert bq._plain(Decimal("11325339581027")) == 11325339581027


def test_errors_say_what_to_do():
    class DefaultCredentialsError(Exception):
        pass

    class Forbidden(Exception):
        pass

    assert "application-default login" in bq._explain(DefaultCredentialsError("x"))
    assert "10 GiB" in bq._explain(Forbidden("Quota exceeded: storage"))
    assert "Access Denied" in bq._explain(Forbidden("Access Denied: Dataset"))
    assert bq._explain(ValueError("x")) is None


class FakeTable:
    def __init__(self, description, field=None, cluster=None):
        self.description, self.num_bytes = description, 123
        self.range_partitioning = type("P", (), {"field": field})() if field else None
        self.clustering_fields = cluster


class FakeClient:
    def __init__(self, existing=None):
        self.table, self.deleted, self.config = existing, 0, None

    def create_dataset(self, dataset, exists_ok):
        assert exists_ok and dataset.location == bq.LOCATION

    def get_table(self, target):
        from google.api_core.exceptions import NotFound
        if self.table is None:
            raise NotFound("no table")
        return self.table

    def delete_table(self, target):
        self.deleted, self.table = self.deleted + 1, None

    def load_table_from_file(self, f, target, job_config):
        self.config, self.table = job_config, FakeTable(job_config.destination_table_description)
        return type("Job", (), {"result": lambda self: None})()


LAYOUT = {"partition": {"column": "day", "month_column": "day_month"}, "cluster": ["city"]}


@pytest.mark.parametrize("existing, deleted", [
    (None, 0),
    (FakeTable("mine", "day_month", ["city"]), 0),       # same layout: replaced in place
    (FakeTable("mine", "day_month", ["borough"]), 1),    # the data changed shape
])
def test_load_replaces_our_own_table(tmp_path, monkeypatch, existing, deleted):
    monkeypatch.setattr(bq, "GCP_PROJECT", "my-gcp")
    (tmp_path / "f").write_bytes(b"x")
    client = FakeClient(existing)
    assert bq._load(client, tmp_path / "f", "my-gcp.pulseboard.t", LAYOUT, "mine") == 123
    assert client.deleted == deleted
    assert client.config.write_disposition == "WRITE_TRUNCATE" and client.config.clustering_fields == ["city"]
    assert client.config.range_partitioning.field == "day_month"


def test_load_never_touches_other_peoples_tables(tmp_path, monkeypatch):
    monkeypatch.setattr(bq, "GCP_PROJECT", "my-gcp")
    (tmp_path / "f").write_bytes(b"x")
    client = FakeClient(FakeTable("Finance master data"))
    with pytest.raises(bq.BigQueryError, match="left alone"):
        bq._load(client, tmp_path / "f", "my-gcp.pulseboard.t", LAYOUT, "mine")
    assert client.deleted == 0 and client.config is None


def test_month_range_fits_bigquery():
    assert bq.MONTH_RANGE[1] - bq.MONTH_RANGE[0] <= 10_000
