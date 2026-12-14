"""Gold pure logic: reporting lag, buckets, start month, dim_date, DDL/SQL."""

from datetime import date

from clinical_trials.gold import (
    GOLD_TABLES,
    build_statements,
    dim_date_row,
    dim_date_rows,
    gold_ddl,
    lag_bucket,
    reporting_lag_days,
    start_year_month,
)


def test_reporting_lag_full_dates() -> None:
    assert reporting_lag_days(date(2020, 1, 1), date(2021, 1, 1)) == 366
    assert reporting_lag_days(date(2020, 6, 1), date(2020, 6, 1)) == 0
    # Results before recorded completion: kept, not dropped.
    assert reporting_lag_days(date(2020, 6, 1), date(2020, 1, 1)) == -152


def test_reporting_lag_partial_or_missing_is_none() -> None:
    # Silver DATE columns are NULL for partial dates (§6).
    assert reporting_lag_days(None, date(2021, 1, 1)) is None
    assert reporting_lag_days(date(2020, 1, 1), None) is None
    assert reporting_lag_days(None, None) is None


def test_lag_bucket_boundaries() -> None:
    assert lag_bucket(None) is None
    assert lag_bucket(-1)[0] == 0
    assert lag_bucket(0) == (1, "0-90 days")
    assert lag_bucket(90)[0] == 1
    assert lag_bucket(91)[0] == 2
    assert lag_bucket(365)[0] == 3
    assert lag_bucket(366)[0] == 4
    assert lag_bucket(1095)[0] == 5
    assert lag_bucket(1096) == (6, ">1095 days")
    assert lag_bucket(100000)[0] == 6


def test_start_year_month() -> None:
    assert start_year_month("2020-03-15", date(2020, 3, 15), "day") == "2020-03"
    # Month precision used as-is (§6), never coerced to the 1st in Silver.
    assert start_year_month("2020-03", None, "month") == "2020-03"
    # Year-only excluded from the trend, not coerced to January.
    assert start_year_month("2020", None, "year") is None
    assert start_year_month(None, None, None) is None


def test_dim_date_row() -> None:
    row = dim_date_row(date(2026, 12, 14))  # Monday
    assert row["date_key"] == 20261214
    assert row["year"] == 2026
    assert row["quarter"] == 4
    assert row["month"] == 12
    assert row["month_name"] == "December"
    assert row["year_month"] == "2026-12"
    assert row["day"] == 14
    assert row["day_of_week"] == 1
    assert row["day_name"] == "Monday"
    assert row["is_weekend"] is False
    saturday = dim_date_row(date(2026, 12, 12))
    assert saturday["day_of_week"] == 6
    assert saturday["is_weekend"] is True


def test_dim_date_rows_inclusive() -> None:
    rows = dim_date_rows(date(2026, 12, 30), date(2027, 1, 2))
    assert [r["date_key"] for r in rows] == [20261230, 20261231, 20270101, 20270102]
    assert dim_date_rows(date(2027, 1, 2), date(2026, 12, 30)) == []


def test_gold_ddl_covers_all_tables() -> None:
    ddl = gold_ddl("ct_dev")
    assert len(ddl) == len(GOLD_TABLES)
    joined = "\n".join(ddl)
    for table in GOLD_TABLES:
        assert f"ct_dev.gold.{table}" in joined
    assert "reporting_lag_days" in joined
    assert "date_key" in joined


def test_build_statements_read_silver_only_and_overwrite() -> None:
    statements = build_statements("ct_dev")
    assert set(statements) == set(GOLD_TABLES)
    for table, sql in statements.items():
        assert f"INSERT OVERWRITE ct_dev.gold.{table}" in sql
        assert "ct_dev.silver." in sql
        assert "bronze" not in sql.lower()


def test_agg_sql_grouping() -> None:
    statements = build_statements("ct_dev")
    assert "GROUP BY c.condition, s.overall_status" in (
        statements["agg_trials_by_condition"]
    )
    sponsor = statements["agg_trials_by_sponsor"]
    assert "sp.role = 'lead'" in sponsor
    assert "GROUP BY sp.sponsor_name, sp.sponsor_class" in sponsor
    assert "GROUP BY f.country, s.overall_status" in (
        statements["agg_trials_by_country_status"]
    )
    trend = statements["agg_recruitment_trend"]
    assert "start_date_precision = 'month'" in trend
    lag = statements["agg_results_reporting_lag"]
    assert "has_results" in lag
    assert "completion_date IS NOT NULL" in lag
    assert "results_first_post_date IS NOT NULL" in lag
    # Bucket bounds mirror the pure helper.
    assert "BETWEEN 0 AND 90" in lag
    assert "BETWEEN 731 AND 1095" in lag
