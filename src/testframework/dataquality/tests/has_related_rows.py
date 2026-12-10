from typing import NoReturn, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from testframework.dataquality._base import Test

_KEY = "__has_related_rows_key"
_RELATED_KEY = "__has_related_rows_related_key"
_COUNT = "__has_related_rows_count"


def _dataframe_types() -> tuple[type, ...]:
    """
    Returns the classes of a pyspark DataFrame, including the Spark Connect DataFrame.

    In PySpark 3.5 the Spark Connect DataFrame is not a subclass of
    `pyspark.sql.DataFrame`. In PySpark 4 it is. The Spark Connect module needs extra
    packages (for example pandas and grpcio); if they are not installed, only
    `pyspark.sql.DataFrame` is returned.

    Returns:
        tuple[type, ...]: The DataFrame classes that are accepted as related_df.
    """
    try:
        from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
    except ImportError:
        return (DataFrame,)
    return (DataFrame, ConnectDataFrame)


class HasRelatedRows(Test):
    """
    Returns True if a row has at least `min_count` related rows in another DataFrame.

    A related row is a row of `related_df` where `related_col` is equal to the value
    in the tested column. Rows of `related_df` with a null in `related_col` are not
    counted. To count only some related rows, use `.filter()` on `related_df`.

    The tested column does not have to be the primary key. `test_value` is the number
    of related rows, as a string. If the tested column is null, `test_value` is null
    and `nullable` gives the result.

    Args:
        related_df (DataFrame): The DataFrame with the related rows.
        related_col (str): The column in `related_df` that refers to the tested column.
        min_count (int): The minimum number of related rows (default: 1).
        name (str): Name of the test (default: "HasRelatedRows").

    Raises:
        TypeError: If related_df is not a pyspark DataFrame, if min_count is not an
            int, or (when the test runs) if the tested column and related_col do not
            have the same data type.
        ValueError: If related_col is not a column of related_df, or if min_count is
            smaller than 1.
    """

    def __init__(
        self,
        *,
        related_df: DataFrame,
        related_col: str,
        min_count: int = 1,
        name: str = "HasRelatedRows",
    ) -> None:
        if not isinstance(related_df, _dataframe_types()):
            raise TypeError(
                f"related_df must be a pyspark DataFrame, but is: {type(related_df)}"
            )
        if related_col not in related_df.columns:
            raise ValueError(
                f"Column '{related_col}' not found in related_df. "
                f"Available columns: {sorted(related_df.columns)}"
            )
        if isinstance(min_count, bool) or not isinstance(min_count, int):
            raise TypeError(f"min_count must be an int, but is: {type(min_count)}")
        if min_count < 1:
            raise ValueError(f"min_count must be 1 or more, but is: {min_count}")
        super().__init__(name=name)
        self.related_df = related_df
        self.related_col = related_col
        self.min_count = min_count

    def test(
        self,
        df: DataFrame,
        col: str,
        primary_key: str,
        nullable: bool,
        test_name: Optional[str] = None,
    ) -> DataFrame:
        """
        Counts the related rows of each row of df and returns the results in long-format.

        Args:
            df (DataFrame): The DataFrame to test.
            col (str): The name of the column to test.
            primary_key (str): The column name of the primary key.
            nullable (bool): Flag indicating whether the column is allowed to have Null values.
            test_name (Optional[str]): Optional explicit test name, emitted as test_name in long-format.
                Defaults to "{col}__{self.name}".

        Returns:
            DataFrame: A DataFrame with the test results in long-format.

        Raises:
            TypeError: If col and related_col do not have the same data type.
        """
        col_type = df.schema[col].dataType
        related_type = self.related_df.schema[self.related_col].dataType
        if col_type != related_type:
            raise TypeError(
                f"Column '{col}' ({col_type}) and related_col '{self.related_col}' "
                f"({related_type}) must have the same data type"
            )

        # New column names keep the join unambiguous, also if related_df comes from df.
        counts = (
            self.related_df.where(F.col(self.related_col).isNotNull())
            .groupBy(F.col(self.related_col).alias(_RELATED_KEY))
            .agg(F.count(F.lit(1)).alias(_COUNT))
        )
        tested = df.select(
            F.col(primary_key).alias("primary_key"), F.col(col).alias(_KEY)
        )
        joined = tested.join(counts, F.col(_KEY) == F.col(_RELATED_KEY), how="left")

        key_is_null = F.col(_KEY).isNull()
        count = F.coalesce(F.col(_COUNT), F.lit(0))
        result_test_name = test_name if test_name is not None else f"{col}__{self.name}"

        return joined.select(
            F.col("primary_key"),
            F.lit(result_test_name).alias("test_name"),
            F.lit(col).alias("test_col"),
            F.when(key_is_null, F.lit(None))
            .otherwise(count.cast(StringType()))
            .alias("test_value"),
            F.when(key_is_null, F.lit(nullable))
            .otherwise(count >= F.lit(self.min_count))
            .alias("test_result"),
            F.lit(self.description if self.description else self.name).alias(
                "test_description"
            ),
        )

    def _test_impl(self, df: DataFrame, col: str, nullable: bool) -> NoReturn:
        """
        Not used: this test needs a join, so `test()` does the work.

        Args:
            df (DataFrame): The DataFrame containing the column to test.
            col (str): The name of the column to test.
            nullable (bool): Flag indicating whether the column can contain null values.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError("HasRelatedRows does the test in test()")

    def __str__(self) -> str:
        return (
            f"{self.name}(related_col={self.related_col}, min_count={self.min_count})"
        )
