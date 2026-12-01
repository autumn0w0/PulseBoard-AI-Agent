"""python -m pytest tests/test_sql_guard.py  (no database needed)"""
import pytest

from pipelines.analyst.sql_guard import UnsafeSQL, check_sql

OK = [
    "SELECT COUNT(*) AS value FROM data",
    "select genre as label, sum(box_office_m) as value from data group by 1 order by 2 desc limit 10;",
    "WITH t AS (SELECT genre, AVG(imdb_rating) r FROM data GROUP BY 1) SELECT genre AS label, r AS value FROM t",
    "SELECT date_trunc('month', order_date)::date AS period, SUM(sales) AS value FROM data GROUP BY 1 ORDER BY 1",
    "SELECT title, country FROM data WHERE country ILIKE 'usa' AND title <> 'a;b' LIMIT 50",
    "SELECT a.genre AS label, COUNT(*) AS value FROM data a JOIN data b ON a.id = b.id GROUP BY 1",
    "SELECT genre FROM data UNION SELECT country FROM data",
    "SELECT g AS period, 1 AS value FROM generate_series(1, 3) AS g",
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY runtime) AS value FROM data",
]
BAD = [
    "SELECT * FROM p_0123456789ab.data",
    "SELECT * FROM public.users",
    "SELECT * FROM users",
    "SELECT * FROM pg_catalog.pg_tables",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM pg_user",
    "SELECT query_to_xml('select * from users', true, true, '')",
    "SELECT set_config('search_path', 'public', true)",
    "SELECT current_setting('search_path')",
    "SELECT pg_read_file('/etc/passwd')",
    "SELECT 1; DROP TABLE data",
    "DELETE FROM data",
    "UPDATE data SET x = 1",
    "INSERT INTO data VALUES (1)",
    "DROP TABLE data",
    "SELECT * INTO newtable FROM data",
    "",
    "WITH x AS (DELETE FROM data RETURNING *) SELECT * FROM x",
    "SELECT * FROM data FOR UPDATE",
]


@pytest.mark.parametrize("sql", OK)
def test_allowed(sql):
    assert check_sql(sql)


@pytest.mark.parametrize("sql", BAD)
def test_blocked(sql):
    with pytest.raises(UnsafeSQL):
        check_sql(sql)
