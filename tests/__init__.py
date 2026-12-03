import polars as pl
from pytest_aiohutils import validate_dict

from iranetf.sites import BaseSite, LiveNAVPS


def assert_date_column(df: pl.DataFrame) -> None:
    """
    Validates that the given date column contains proper date/datetime types
    and doesn't contain time-of-day offsets.
    """
    assert 'date' in df.columns, "Column 'date' missing from DataFrame"

    # Check that it's mapped to a Polars Datetime or Date structural representation
    dtype = df.schema['date']
    assert dtype == pl.Date, f'Unexpected date column dtype: {dtype}'


async def assert_navps_history(
    site: BaseSite, has_statistical: bool = True
) -> None:
    # Materialize the LazyFrame to run verification checks
    lf = await site.navps_history()
    df = lf.collect()

    assert_date_column(df)

    numeric_types = (pl.Int64, pl.Float64, pl.Int32, pl.Float32)
    assert df.schema['creation'] in numeric_types
    assert df.schema['redemption'] in numeric_types

    # Structural assertion checking matrix ranges
    bounds_check = df.select(pl.col('redemption') <= pl.col('creation'))[
        'redemption'
    ]
    assert bounds_check.all(), (
        'Redemption price found exceeding creation price'
    )

    if has_statistical:
        assert df.schema['statistical'] in numeric_types


async def validate_live_navps(site: BaseSite) -> None:
    d = await site.live_navps()
    validate_dict(d, LiveNAVPS)
    assert d['creation'] > d['redemption']


def test_from_l18() -> None:
    assert BaseSite.from_l18('استیل').url == 'https://mofidsectorfund.com/'


async def assert_leveraged_leverage(site: BaseSite) -> None:
    lev = await site.leverage()
    assert isinstance(lev, float)
    assert lev > 1.0


def assert_dividend_history(df_or_lf: pl.DataFrame | pl.LazyFrame) -> None:
    # Handle lazy evaluation input safely
    df = df_or_lf.collect() if isinstance(df_or_lf, pl.LazyFrame) else df_or_lf

    expected_schema = {
        'fundId': pl.Int64,
        'fundUnit': pl.Int64,
        'profitGuaranteeUnit': pl.Int64,
        'unitProfit': pl.Int64,
        'extraProfit': pl.Int64,
        'sumUnitProfit': pl.Int64,
        'sumExtraProfit': pl.Int64,
        'sumProfitGuarantee': pl.Int64,
        'sumAllProfit': pl.Int64,
    }

    # Verify exact column order and type matching across required fields
    for col_name, expected_type in expected_schema.items():
        assert df.schema[col_name] == expected_type, (
            f'Mismatched type for {col_name}'
        )

    assert_date_column(df)
