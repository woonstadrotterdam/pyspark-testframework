import pytest
from pyspark.sql import functions as F

from testframework.dataquality.dataframe import DataFrameTester
from testframework.dataquality.tests import Condition


def _results(result_df):
    return sorted(
        (row.primary_key, row.test_name, row.test_result) for row in result_df.collect()
    )


@pytest.fixture(scope="module")
def area_df(spark):
    data = [
        (1, 50, 60),  # living area smaller than total area: passes
        (2, 70, 60),  # living area larger than total area: fails
        (3, None, 40),  # null in the main column
        (4, 30, None),  # null in the other column
    ]
    return spark.createDataFrame(data, ["id", "living_area", "total_area"])


def test_condition_one_column(area_df):
    test = Condition(condition=F.col("living_area") > 60)
    result_df = test.test(area_df, col="living_area", primary_key="id", nullable=True)

    assert _results(result_df) == [
        (1, "living_area__Condition", False),
        (2, "living_area__Condition", True),
        (3, "living_area__Condition", True),
        (4, "living_area__Condition", False),
    ]


def test_condition_two_columns(area_df):
    test = Condition(condition=F.col("living_area") <= F.col("total_area"))
    result_df = test.test(area_df, col="living_area", primary_key="id", nullable=True)

    assert _results(result_df) == [
        (1, "living_area__Condition", True),
        (2, "living_area__Condition", False),
        (3, "living_area__Condition", True),
        # The condition gives null because total_area is null: the test fails.
        (4, "living_area__Condition", False),
    ]


def test_condition_null_in_col_nullable_true(area_df):
    test = Condition(condition=F.col("living_area") <= F.col("total_area"))
    result_df = test.test(area_df, col="living_area", primary_key="id", nullable=True)

    row = result_df.filter(F.col("primary_key") == 3).collect()[0]
    assert row.test_value is None
    assert row.test_result is True


def test_condition_null_in_col_nullable_false(area_df):
    test = Condition(condition=F.col("living_area") <= F.col("total_area"))
    result_df = test.test(area_df, col="living_area", primary_key="id", nullable=False)

    row = result_df.filter(F.col("primary_key") == 3).collect()[0]
    assert row.test_value is None
    assert row.test_result is False


def test_condition_result_columns(area_df):
    test = Condition(condition=F.col("living_area") <= F.col("total_area"))
    result_df = test.test(area_df, col="living_area", primary_key="id", nullable=True)

    row = result_df.filter(F.col("primary_key") == 1).collect()[0]
    assert row.test_col == "living_area"
    assert row.test_value == "50"
    assert row.test_description == "Condition"


def test_condition_with_filter_rows(area_df, spark):
    tester = DataFrameTester(df=area_df, primary_key="id", spark=spark)
    result_df = tester.test(
        col="living_area",
        test=Condition(condition=F.col("living_area") <= F.col("total_area")),
        nullable=False,
        filter_rows=F.col("total_area").isNotNull(),
    )

    assert _results(result_df) == [
        (1, "living_area__Condition", True),
        (2, "living_area__Condition", False),
        (3, "living_area__Condition", False),
    ]


def test_condition_custom_name(area_df, spark):
    tester = DataFrameTester(df=area_df, primary_key="id", spark=spark)
    result_df = tester.test(
        col="living_area",
        test=Condition(
            condition=F.col("living_area") <= F.col("total_area"),
            name="LivingAreaNotLargerThanTotalArea",
        ),
        nullable=True,
    )

    assert {row.test_name for row in result_df.collect()} == {
        "living_area__LivingAreaNotLargerThanTotalArea"
    }
    assert {row.test_description for row in result_df.collect()} == {
        "LivingAreaNotLargerThanTotalArea"
    }


def test_condition_not_a_column():
    with pytest.raises(TypeError):
        Condition(condition="living_area <= total_area")


def test_condition_keyword_only():
    with pytest.raises(TypeError):
        Condition(F.col("living_area") > 0)


def test_condition_str():
    test = Condition(condition=F.col("living_area") > 0, name="PositiveArea")
    assert str(test).startswith("PositiveArea(condition=")
    assert repr(test) == str(test)


@pytest.mark.parametrize(
    "make_condition",
    [
        lambda: F.col("total_area") - F.col("living_area"),
        lambda: F.lit("yes"),
        lambda: F.lit(None),
    ],
    ids=["numeric", "string", "null"],
)
def test_condition_not_boolean(area_df, make_condition):
    test = Condition(condition=make_condition())
    with pytest.raises(TypeError, match="must give a boolean"):
        test.test(area_df, col="living_area", primary_key="id", nullable=True)


def test_condition_spark_connect_column():
    # pyspark.sql.connect.column raises ImportError without the Spark Connect packages,
    # in PySpark 3.5 and 4. pyspark.sql.connect.functions does not in PySpark 4.
    pytest.importorskip("pyspark.sql.connect.column")
    from pyspark.sql.connect import functions as connect_functions

    test = Condition(condition=connect_functions.col("living_area") > 0)
    assert test.condition is not None
