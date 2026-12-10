import pytest
from pyspark.sql import functions as F

from testframework.dataquality.dataframe import DataFrameTester
from testframework.dataquality.tests import HasRelatedRows


def _results(result_df):
    return sorted(
        (row.primary_key, row.test_result, row.test_value)
        for row in result_df.collect()
    )


@pytest.fixture(scope="module")
def rooms_df(spark):
    data = [
        ("R1", "Toiletruimte", "D1"),  # two toilets
        ("R2", "Toiletruimte", "D1"),  # no toilet
        ("R3", "Toiletruimte", "D2"),  # one toilet
        ("R4", "Woonkamer", "D2"),  # no toilet, other room type
        ("R5", "Toiletruimte", None),  # null in the tested column
    ]
    return spark.createDataFrame(data, ["room_id", "room_type", "dwelling_id"])


@pytest.fixture(scope="module")
def toilets_df(spark):
    data = [
        ("T1", "R1"),
        ("T2", "R1"),
        ("T3", "R3"),
        ("T4", None),  # null in the related column
        ("T5", "R9"),  # no row in rooms_df
    ]
    return spark.createDataFrame(data, ["toilet_id", "room_id"])


def _room_ids_df(rooms_df):
    # The tested column is not the primary key, so it gets its own name.
    return rooms_df.withColumn("room_ref", F.col("room_id"))


def test_has_related_rows_counts(rooms_df, toilets_df):
    test = HasRelatedRows(related_df=toilets_df, related_col="room_id")
    df = _room_ids_df(rooms_df).filter(F.col("room_id") != "R5")
    result_df = test.test(df, col="room_ref", primary_key="room_id", nullable=False)

    assert _results(result_df) == [
        ("R1", True, "2"),  # more than one related row
        ("R2", False, "0"),  # no related rows
        ("R3", True, "1"),  # one related row
        ("R4", False, "0"),
    ]


def test_has_related_rows_result_columns(rooms_df, toilets_df):
    test = HasRelatedRows(related_df=toilets_df, related_col="room_id")
    result_df = test.test(
        _room_ids_df(rooms_df), col="room_ref", primary_key="room_id", nullable=False
    )

    assert result_df.columns == [
        "primary_key",
        "test_name",
        "test_col",
        "test_value",
        "test_result",
        "test_description",
    ]
    row = result_df.filter(F.col("primary_key") == "R1").collect()[0]
    assert row.test_name == "room_ref__HasRelatedRows"
    assert row.test_col == "room_ref"
    assert row.test_description == "HasRelatedRows"


def test_has_related_rows_null_in_related_col_not_counted(spark):
    df = spark.createDataFrame([(1, None), (2, "A")], ["id", "key"])
    related_df = spark.createDataFrame([(None,), (None,), ("A",)], "key string")
    test = HasRelatedRows(related_df=related_df, related_col="key")
    result_df = test.test(df, col="key", primary_key="id", nullable=False)

    # The null in `key` of row 1 does not match the nulls in related_df.
    assert _results(result_df) == [(1, False, None), (2, True, "1")]


@pytest.mark.parametrize("nullable", [True, False])
def test_has_related_rows_null_in_tested_col(rooms_df, toilets_df, nullable):
    test = HasRelatedRows(related_df=toilets_df, related_col="room_id")
    result_df = test.test(
        _room_ids_df(rooms_df).withColumn(
            "room_ref",
            F.when(F.col("room_id") == "R5", F.lit(None)).otherwise(F.col("room_ref")),
        ),
        col="room_ref",
        primary_key="room_id",
        nullable=nullable,
    )

    row = result_df.filter(F.col("primary_key") == "R5").collect()[0]
    assert row.test_result is nullable
    assert row.test_value is None


def test_has_related_rows_key_not_primary_key(rooms_df, spark):
    # Two rooms of dwelling D1 and one room of D2; D1 has a kitchen, D2 not.
    kitchens_df = spark.createDataFrame([("K1", "D1")], ["kitchen_id", "dwelling_id"])
    test = HasRelatedRows(related_df=kitchens_df, related_col="dwelling_id")
    df = rooms_df.filter(F.col("dwelling_id").isNotNull())
    result_df = test.test(df, col="dwelling_id", primary_key="room_id", nullable=False)

    assert _results(result_df) == [
        ("R1", True, "1"),
        ("R2", True, "1"),
        ("R3", False, "0"),
        ("R4", False, "0"),
    ]


def test_has_related_rows_min_count(rooms_df, toilets_df):
    test = HasRelatedRows(related_df=toilets_df, related_col="room_id", min_count=2)
    df = _room_ids_df(rooms_df).filter(F.col("room_id").isin("R1", "R2", "R3"))
    result_df = test.test(df, col="room_ref", primary_key="room_id", nullable=False)

    assert _results(result_df) == [
        ("R1", True, "2"),
        ("R2", False, "0"),
        ("R3", False, "1"),
    ]


def test_has_related_rows_related_df_from_same_df(spark):
    # A room is related to a parent room in the same DataFrame.
    df = spark.createDataFrame(
        [("A", None), ("B", "A"), ("C", "A"), ("D", "B")], ["room_id", "parent_id"]
    )
    test = HasRelatedRows(related_df=df, related_col="parent_id")
    result_df = test.test(df, col="room_id", primary_key="room_id", nullable=False)

    assert _results(result_df) == [
        ("A", True, "2"),
        ("B", True, "1"),
        ("C", False, "0"),
        ("D", False, "0"),
    ]


def test_has_related_rows_with_tester(rooms_df, toilets_df, spark):
    tester = DataFrameTester(
        df=_room_ids_df(rooms_df),
        primary_key="room_id",
        spark=spark,
        context_cols=["room_type", "dwelling_id"],
    )
    result_df = tester.test(
        col="room_ref",
        test=HasRelatedRows(related_df=toilets_df, related_col="room_id"),
        test_name="ToiletruimteBevatToilet",
        nullable=False,
        filter_rows=F.col("room_type") == "Toiletruimte",
        description="Each toilet room has a toilet",
    )

    rows = sorted(result_df.collect(), key=lambda row: row.primary_key)
    assert [
        (row.primary_key, row.test_result, row.test_value, row.dwelling_id)
        for row in rows
    ] == [
        ("R1", True, "2", "D1"),
        ("R2", False, "0", "D1"),
        ("R3", True, "1", "D2"),
        ("R5", False, "0", None),
    ]
    assert {row.test_name for row in rows} == {"ToiletruimteBevatToilet"}
    assert {row.test_description for row in rows} == {"Each toilet room has a toilet"}
    assert {row.room_type for row in rows} == {"Toiletruimte"}
    assert tester.results.count() == 4


def test_has_related_rows_filter_on_related_df(rooms_df, spark):
    toilets_df = spark.createDataFrame(
        [("T1", "R1", True), ("T2", "R2", False)], ["toilet_id", "room_id", "working"]
    )
    test = HasRelatedRows(
        related_df=toilets_df.filter(F.col("working")), related_col="room_id"
    )
    df = _room_ids_df(rooms_df).filter(F.col("room_id").isin("R1", "R2"))
    result_df = test.test(df, col="room_ref", primary_key="room_id", nullable=False)

    assert _results(result_df) == [("R1", True, "1"), ("R2", False, "0")]


def test_has_related_rows_different_types(spark):
    df = spark.createDataFrame([(1, "1")], ["id", "key"])
    related_df = spark.createDataFrame([(1,)], "key int")
    test = HasRelatedRows(related_df=related_df, related_col="key")

    with pytest.raises(TypeError):
        test.test(df, col="key", primary_key="id", nullable=False)


def test_has_related_rows_related_col_not_found(toilets_df):
    with pytest.raises(ValueError):
        HasRelatedRows(related_df=toilets_df, related_col="unknown")


@pytest.mark.parametrize("min_count", [0, -1])
def test_has_related_rows_min_count_below_one(toilets_df, min_count):
    with pytest.raises(ValueError):
        HasRelatedRows(
            related_df=toilets_df, related_col="room_id", min_count=min_count
        )


@pytest.mark.parametrize("min_count", [True, 1.5, "1"])
def test_has_related_rows_min_count_not_an_int(toilets_df, min_count):
    with pytest.raises(TypeError):
        HasRelatedRows(
            related_df=toilets_df, related_col="room_id", min_count=min_count
        )


def test_has_related_rows_related_df_not_a_dataframe():
    with pytest.raises(TypeError):
        HasRelatedRows(related_df=[("T1", "R1")], related_col="room_id")


def test_has_related_rows_keyword_only(toilets_df):
    with pytest.raises(TypeError):
        HasRelatedRows(toilets_df, "room_id")


def test_has_related_rows_str(toilets_df):
    test = HasRelatedRows(related_df=toilets_df, related_col="room_id", min_count=2)
    assert str(test) == "HasRelatedRows(related_col=room_id, min_count=2)"


def test_has_related_rows_test_impl_not_used(rooms_df, toilets_df):
    test = HasRelatedRows(related_df=toilets_df, related_col="room_id")
    with pytest.raises(NotImplementedError):
        test._test_impl(rooms_df, "room_id", nullable=False)
