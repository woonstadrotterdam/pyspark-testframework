import pytest
from pyspark.errors import AnalysisException
from pyspark.sql.functions import col
from pyspark.sql.types import BooleanType, IntegerType, StructField, StructType

from testframework.dataquality.dataframe import DataFrameTester
from testframework.dataquality.tests import ValidNumericRange


@pytest.fixture(scope="module")
def sample_df(spark):
    data = [
        (1, "Alice", 10),
        (2, "Bob", 20),
        (3, "Cathy", 30),
        (4, "David", 40),
        (5, "Eve", None),
    ]
    columns = ["id", "name", "value"]
    return spark.createDataFrame(data, columns)


@pytest.fixture(scope="module")
def duplicate_key_df(spark):
    data = [(1, "Alice", 10), (1, "Bob", 20), (3, "Cathy", 30), (4, "David", 40)]
    columns = ["id", "name", "value"]
    return spark.createDataFrame(data, columns)


def test_init(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    assert tester.df.count() == 5
    assert tester.primary_key == "id"


def test_unique_columns(sample_df, spark):
    unique_df = DataFrameTester.unique_columns(sample_df)
    assert set(unique_df.columns) == {"id", "name", "value"}


def test_check_primary_key(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    assert tester.df.count() == 5


def test_check_primary_key_error(duplicate_key_df, spark):
    with pytest.raises(ValueError):
        DataFrameTester(df=duplicate_key_df, primary_key="id", spark=spark)


def test_assert_primary_key_unique(sample_df):
    DataFrameTester.assert_primary_key_unique(sample_df, "id")


def test_assert_primary_key_unique_error(duplicate_key_df):
    with pytest.raises(ValueError):
        DataFrameTester.assert_primary_key_unique(duplicate_key_df, "id")


def test_get_primary_keys(sample_df):
    primary_keys = DataFrameTester.potential_primary_keys(sample_df)
    assert primary_keys == ["id", "name", "value"]


def test_test_method(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    valid_numeric_range = ValidNumericRange(min_value=30)
    result_df = tester.test(col="value", test=valid_numeric_range, nullable=True)
    assert "primary_key" in result_df.columns
    assert "test_name" in result_df.columns
    assert "test_col" in result_df.columns
    assert "test_result" in result_df.columns
    assert result_df.filter(result_df["test_result"]).count() == 3


def test_test_method_with_filter(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    valid_numeric_range = ValidNumericRange(min_value=30)
    result_df = tester.test(
        col="value",
        test=valid_numeric_range,
        nullable=True,
        filter_rows=col("value") > 10,
    )
    assert "primary_key" in result_df.columns
    assert "test_name" in result_df.columns
    assert "test_col" in result_df.columns
    assert "test_result" in result_df.columns
    assert result_df.filter(result_df["test_result"]).count() == 2
    assert result_df.count() == 3


def test_test_method_with_return_extra_cols(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    valid_numeric_range = ValidNumericRange(min_value=30)
    result_df = tester.test(
        col="value", test=valid_numeric_range, nullable=True, return_extra_cols=["name"]
    )
    assert "primary_key" in result_df.columns
    assert "test_name" in result_df.columns
    assert "test_col" in result_df.columns
    assert "test_result" in result_df.columns
    assert result_df.filter(result_df["test_result"]).count() == 3
    assert result_df.filter(result_df["name"].isNotNull()).count() == 5


@pytest.mark.parametrize("context_col", ["name", "value"])
def test_test_method_with_context_cols(sample_df, spark, context_col):
    # "value" is also the tested column: it must stay a filled context column.
    tester = DataFrameTester(
        df=sample_df, primary_key="id", spark=spark, context_cols=[context_col]
    )
    valid_numeric_range = ValidNumericRange(min_value=30)
    result_df = tester.test(col="value", test=valid_numeric_range, nullable=True)

    filled = sample_df.filter(col(context_col).isNotNull()).count()
    # The returned result from .test and the internal results keep the
    # values of the context column
    for df in (result_df, tester.results):
        assert df.filter(col(context_col).isNotNull()).count() == filled


def test_test_method_with_dummy_run(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    valid_numeric_range = ValidNumericRange(min_value=30)
    result_df = tester.test(
        col="value", test=valid_numeric_range, nullable=True, dummy_run=True
    )
    assert "primary_key" in result_df.columns
    assert "test_name" in result_df.columns
    assert "test_col" in result_df.columns
    assert "test_result" in result_df.columns
    assert result_df.filter(result_df["test_result"]).count() == 3
    assert tester.results.count() == 0  # No results should be saved in dummy run


def test_add_custom_test_result(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    custom_test_data = [(1, True), (2, False), (3, True), (4, False)]
    custom_test_columns = ["id", "custom_test"]
    custom_test_result = spark.createDataFrame(custom_test_data, custom_test_columns)

    updated_results = tester.add_custom_test_result(
        result=custom_test_result,
        name="custom_test",
        description="This is a custom test",
        fillna_value=False,
    )

    assert "primary_key" in updated_results.columns
    assert "test_name" in updated_results.columns
    assert "test_col" in updated_results.columns
    assert "test_result" in updated_results.columns
    # Check that the custom test was added with correct description
    custom_test_rows = updated_results.filter(
        col("test_name") == "custom_test"
    ).collect()
    assert len(custom_test_rows) > 0
    assert custom_test_rows[0]["test_description"] == "This is a custom test"
    assert updated_results.filter(col("test_result")).count() == 2
    assert updated_results.filter(~col("test_result")).count() == 2


def test_add_custom_test_result_with_context_cols_and_return_extra(sample_df, spark):
    tester = DataFrameTester(
        df=sample_df, primary_key="id", spark=spark, context_cols=["name"]
    )
    custom_test_data = [(1, True), (2, False), (3, True), (4, False)]
    custom_test_columns = ["id", "custom_test"]
    custom_test_result = spark.createDataFrame(custom_test_data, custom_test_columns)

    updated_results = tester.add_custom_test_result(
        result=custom_test_result,
        name="custom_test",
        description="This is a custom test",
        return_extra_cols=["value"],
    )

    # Should include the context column and requested return extra col
    assert "primary_key" in updated_results.columns
    assert "name" in updated_results.columns
    assert "test_col" in updated_results.columns
    assert "test_result" in updated_results.columns
    assert "name" in updated_results.columns
    assert "value" in updated_results.columns
    # The internal results should retain the context column as well
    assert "name" in tester.results.columns


def test_add_custom_test_result_return_extra_cols(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    custom_test_data = [(1, True), (2, False), (3, True), (4, False)]
    custom_test_columns = ["id", "custom_test"]
    custom_test_result = spark.createDataFrame(custom_test_data, custom_test_columns)

    updated_results = tester.add_custom_test_result(
        result=custom_test_result,
        name="custom_test",
        description="This is a custom test",
        return_extra_cols=["name"],
    )

    assert "primary_key" in updated_results.columns
    assert "name" in updated_results.columns
    assert "test_col" in updated_results.columns
    assert "test_result" in updated_results.columns
    assert "name" in updated_results.columns
    assert updated_results.filter(col("test_result")).count() == 2
    assert updated_results.filter(updated_results["name"].isNotNull()).count() == 4


def test_add_custom_test_result_duplicate_primary_key(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    invalid_test_data = [(1, True), (2, False), (1, True), (4, False)]
    invalid_test_columns = ["id", "invalid_test"]
    invalid_test_result = spark.createDataFrame(invalid_test_data, invalid_test_columns)

    with pytest.raises(
        ValueError, match="primary_key .* is not unique in test_result DataFrame"
    ):
        tester.add_custom_test_result(result=invalid_test_result, name="invalid_test")


def test_add_custom_test_result_invalid_result_type(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    with pytest.raises(TypeError, match="test_result should be a pyspark DataFrame"):
        tester.add_custom_test_result(result=[(1, True)], name="custom_test")


def test_add_custom_test_result_primary_key_not_found(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    invalid_test_result = spark.createDataFrame(
        [(1, True)], ["wrong_key", "custom_test"]
    )

    with pytest.raises(ValueError, match="primary_key 'id' not found in DataFrame"):
        tester.add_custom_test_result(result=invalid_test_result, name="custom_test")


def test_add_custom_test_result_column_not_found(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    invalid_test_data = [(1, True), (2, False), (3, True), (4, False)]
    invalid_test_columns = ["id", "custom_test"]
    invalid_test_result = spark.createDataFrame(invalid_test_data, invalid_test_columns)

    with pytest.raises(
        ValueError,
        match="A column with test_name 'missing_test' not found in test_result DataFrame",
    ):
        tester.add_custom_test_result(result=invalid_test_result, name="missing_test")


def test_add_custom_test_result_invalid_description_type(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    invalid_test_data = [(1, True), (2, False), (3, True), (4, False)]
    invalid_test_columns = ["id", "custom_test"]
    invalid_test_result = spark.createDataFrame(invalid_test_data, invalid_test_columns)

    with pytest.raises(TypeError, match="test_description must be of type string"):
        tester.add_custom_test_result(
            result=invalid_test_result, name="custom_test", description=123
        )


def test_add_custom_test_result_with_value_column(sample_df, spark):
    """Test custom test result with value column functionality."""
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)

    # Create custom test data with a value column
    custom_test_data = [
        (1, True, "test_value_1"),
        (2, False, "test_value_2"),
        (3, True, "test_value_3"),
        (4, False, "test_value_4"),
    ]
    custom_test_columns = ["id", "custom_test", "test_values"]
    custom_test_result = spark.createDataFrame(custom_test_data, custom_test_columns)

    updated_results = tester.add_custom_test_result(
        result=custom_test_result,
        name="custom_test",
        description="Custom test with value column",
        value_column="test_values",
    )

    # Check that the test_value column contains the actual values instead of "N/A"
    custom_test_rows = updated_results.filter(
        col("test_name") == "custom_test"
    ).collect()
    assert len(custom_test_rows) == 4

    # Verify that test_value contains the actual values from the value_column
    test_values = [row["test_value"] for row in custom_test_rows]
    assert "test_value_1" in test_values
    assert "test_value_2" in test_values
    assert "test_value_3" in test_values
    assert "test_value_4" in test_values
    assert "N/A" not in test_values


def test_add_custom_test_result_with_value_column_not_found(sample_df, spark):
    """Test that ValueError is raised when value_column is not found in result DataFrame."""
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)

    custom_test_data = [(1, True), (2, False), (3, True), (4, False)]
    custom_test_columns = ["id", "custom_test"]
    custom_test_result = spark.createDataFrame(custom_test_data, custom_test_columns)

    with pytest.raises(
        ValueError,
        match="value_column 'nonexistent_column' not found in result DataFrame",
    ):
        tester.add_custom_test_result(
            result=custom_test_result,
            name="custom_test",
            value_column="nonexistent_column",
        )


def test_summary(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    tester.test(col="value", test=ValidNumericRange(min_value=11), nullable=True)
    summary_df = tester.summary

    # Check the structure of the summary DataFrame
    assert set(summary_df.columns) == {
        "test_name",
        "test_col",
        "test_description",
        "primary_key_col",
        "n_tests",
        "n_passed",
        "percentage_passed",
        "n_failed",
        "percentage_failed",
        "timestamp",
    }

    summary_data = summary_df.collect()
    assert len(summary_data) == 1

    # Verify the summary for the test
    test_summary = summary_data[0]
    assert test_summary["test_name"] == "value__ValidNumericRange"
    assert test_summary["test_col"] == "value"
    assert test_summary["primary_key_col"] == "id"
    assert test_summary["n_tests"] == 5
    assert test_summary["n_passed"] == 4
    assert test_summary["n_failed"] == 1
    assert test_summary["percentage_passed"] == 80.0
    assert test_summary["percentage_failed"] == 20.0
    assert test_summary["timestamp"] is not None


def test_summary_after_filter(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    tester.test(
        col="value",
        test=ValidNumericRange(min_value=11),
        nullable=True,
        filter_rows=col("name") != "Cathy",
    )
    summary_df = tester.summary

    assert set(summary_df.columns) == {
        "test_name",
        "test_col",
        "test_description",
        "primary_key_col",
        "n_tests",
        "n_passed",
        "percentage_passed",
        "n_failed",
        "percentage_failed",
        "timestamp",
    }

    summary_data = summary_df.collect()
    assert len(summary_data) == 1

    # Verify the summary for the test
    test_summary = summary_data[0]
    assert test_summary["test_name"] == "value__ValidNumericRange"
    assert test_summary["test_col"] == "value"
    assert test_summary["primary_key_col"] == "id"
    assert test_summary["n_tests"] == 4
    assert test_summary["n_passed"] == 3
    assert test_summary["n_failed"] == 1
    assert test_summary["percentage_passed"] == 75.0
    assert test_summary["percentage_failed"] == 25.0


def test_summary_empty_df(spark):
    schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("test_bool", BooleanType(), True),
        ]
    )
    empty_df = spark.createDataFrame([], schema)
    tester = DataFrameTester(df=empty_df, primary_key="id", spark=spark)
    summary_df = tester.summary

    # Expect no rows in the summary DataFrame for an empty input DataFrame
    assert summary_df.count() == 0


def test_passed_tests(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    tester.test(col="value", test=ValidNumericRange(min_value=11), nullable=True)

    assert tester.passed_tests.count() == 4


def test_failed_tests(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    tester.test(col="value", test=ValidNumericRange(min_value=11), nullable=True)

    assert tester.failed_tests.count() == 1


def test_return_failed_rows(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    test_result = tester.test(
        col="value",
        test=ValidNumericRange(min_value=11),
        nullable=True,
        return_failed_rows=True,
    )
    assert test_result.count() == 1


def test_return_failed_rows_custom_test(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    custom_test_data = [(1, True), (2, False), (3, True), (4, False)]
    custom_test_columns = ["id", "custom_test"]
    custom_test_result = spark.createDataFrame(custom_test_data, custom_test_columns)

    updated_results = tester.add_custom_test_result(
        result=custom_test_result,
        name="custom_test",
        description="This is a custom test",
        fillna_value=False,
        return_failed_rows=True,
    )

    assert updated_results.count() == 2


def test_test_without_test_name_keeps_default_name(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    result = tester.test(
        col="value",
        test=ValidNumericRange(min_value=0, max_value=25),
        nullable=True,
    )

    assert {row.test_name for row in result.collect()} == {"value__ValidNumericRange"}
    assert {row.test_name for row in tester.results.collect()} == {
        "value__ValidNumericRange"
    }


def test_test_with_test_name(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    result = tester.test(
        col="value",
        test=ValidNumericRange(min_value=0, max_value=25),
        nullable=True,
        test_name="ValueInRange",
    )

    assert {row.test_name for row in result.collect()} == {"ValueInRange"}
    assert {row.test_name for row in tester.results.collect()} == {"ValueInRange"}
    assert {row.test_name for row in tester.summary.collect()} == {"ValueInRange"}
    assert {row.test_name for row in tester.passed_tests.collect()} == {"ValueInRange"}
    assert {row.test_name for row in tester.failed_tests.collect()} == {"ValueInRange"}

    # The test values and the test column do not change
    values = {row.primary_key: row.test_value for row in result.collect()}
    assert values == {1: "10", 2: "20", 3: "30", 4: "40", 5: None}
    assert {row.test_col for row in result.collect()} == {"value"}


def test_test_with_test_name_and_filter_rows(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    result = tester.test(
        col="value",
        test=ValidNumericRange(min_value=0, max_value=25),
        nullable=False,
        filter_rows=col("value").isNotNull(),
        test_name="ValueInRange",
    )

    assert result.count() == 4
    assert {row.test_name for row in tester.results.collect()} == {"ValueInRange"}
    summary = tester.summary.collect()
    assert len(summary) == 1
    assert summary[0].test_name == "ValueInRange"
    assert summary[0].n_passed == 2
    assert summary[0].n_failed == 2


@pytest.mark.parametrize("test_name", ["value", "name", "id", "value.in.range"])
def test_test_with_test_name_like_column_or_with_dots(sample_df, spark, test_name):
    tester = DataFrameTester(
        df=sample_df, primary_key="id", spark=spark, context_cols=["name"]
    )
    result = tester.test(
        col="value",
        test=ValidNumericRange(min_value=0, max_value=25),
        nullable=True,
        test_name=test_name,
    )

    rows = {row.primary_key: row for row in result.collect()}
    assert {row.test_name for row in rows.values()} == {test_name}
    assert rows[1].test_value == "10"
    assert rows[1].test_result is True
    assert rows[3].test_result is False
    assert rows[1].name == "Alice"


def test_test_with_test_name_not_a_string(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    with pytest.raises(TypeError):
        tester.test(
            col="value",
            test=ValidNumericRange(min_value=0, max_value=25),
            nullable=True,
            test_name=123,
        )


@pytest.mark.parametrize("test_name", ["", "   "])
def test_test_with_empty_test_name(sample_df, spark, test_name):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    with pytest.raises(ValueError, match="test_name must not be empty"):
        tester.test(
            col="value",
            test=ValidNumericRange(min_value=0, max_value=25),
            nullable=True,
            test_name=test_name,
        )


def _store_with_test(tester, name=None, rows=None, overwrite=False):
    tester.test(
        col="value",
        test=ValidNumericRange(min_value=0, max_value=25),
        nullable=True,
        filter_rows=rows,
        test_name=name,
        overwrite=overwrite,
    )


def _store_with_custom(tester, name, rows=None, overwrite=False):
    df = tester.df if rows is None else tester.df.filter(rows)
    result = df.select("id", (col("value") > 0).alias(name))
    tester.add_custom_test_result(result=result, name=name, overwrite=overwrite)


@pytest.mark.parametrize(
    "first, second, name, parameter",
    [
        # the same test twice, with the default name
        (_store_with_test, _store_with_test, None, "test_name"),
        (_store_with_test, _store_with_custom, "ValueCheck", "name"),
        (_store_with_custom, _store_with_test, "ValueCheck", "test_name"),
    ],
)
def test_test_name_used_twice_raises(sample_df, spark, first, second, name, parameter):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    first(tester, name)

    with pytest.raises(ValueError, match=rf"'\w+'.*\b{parameter} parameter"):
        second(tester, name)


def test_dummy_run_does_not_check_or_store_test_name(sample_df, spark):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    test = ValidNumericRange(min_value=0, max_value=25)

    tester.test(col="value", test=test, nullable=True, dummy_run=True)
    tester.test(col="value", test=test, nullable=True)
    tester.test(col="value", test=test, nullable=True, dummy_run=True)

    assert tester.results.count() == sample_df.count()


def _fail_custom_duplicate_key(tester, duplicate_key_df):
    result = duplicate_key_df.select("id", (col("value") > 0).alias("ValueCheck"))
    tester.add_custom_test_result(result=result, name="ValueCheck")


def _fail_custom_extra_col(tester, duplicate_key_df):
    result = tester.df.select("id", (col("value") > 0).alias("ValueCheck"))
    tester.add_custom_test_result(
        result=result, name="ValueCheck", return_extra_cols=["missing"]
    )


def _fail_test_extra_col(tester, duplicate_key_df):
    tester.test(
        col="value",
        test=ValidNumericRange(min_value=0, max_value=25),
        nullable=True,
        test_name="ValueCheck",
        return_extra_cols=["missing"],
    )


@pytest.mark.parametrize(
    "fail, retry, error",
    [
        (_fail_custom_duplicate_key, _store_with_custom, ValueError),
        (_fail_custom_extra_col, _store_with_custom, AnalysisException),
        (_fail_test_extra_col, _store_with_test, AnalysisException),
    ],
)
def test_failed_call_does_not_store_test_name(
    sample_df, duplicate_key_df, spark, fail, retry, error
):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    with pytest.raises(error):
        fail(tester, duplicate_key_df)

    retry(tester, "ValueCheck")
    assert tester.results.count() == sample_df.count()


@pytest.mark.parametrize("store", [_store_with_test, _store_with_custom])
def test_overwrite_replaces_stored_test(sample_df, spark, store):
    tester = DataFrameTester(df=sample_df, primary_key="id", spark=spark)
    store(tester, "ValueCheck")
    tester.results  # merges the first result into the stored results

    store(tester, "ValueCheck", rows=col("id") <= 2, overwrite=True)

    assert {str(row.primary_key) for row in tester.results.collect()} == {"1", "2"}
