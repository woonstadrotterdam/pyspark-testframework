from abc import ABC, abstractmethod
from typing import Optional

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


class DataQualityTest(ABC):
    def __init__(self, name: str, description: Optional[str] = None):
        self.name = name
        self.description = description

    @abstractmethod
    def test(
        self,
        df: DataFrame,
        col: str,
        primary_key: str,
        nullable: bool,
        test_name: Optional[str] = None,
    ) -> DataFrame:
        pass

    @abstractmethod
    def _test_impl(self, df: DataFrame, col: str, nullable: bool) -> Column:
        pass

    def result_test_name(self, col: str, test_name: Optional[str] = None) -> str:
        """
        Returns the test name in the results: test_name if given, else "{col}__{self.name}".
        """
        return test_name if test_name is not None else f"{col}__{self.name}"

    @abstractmethod
    def __str__(self) -> str:
        pass

    def __repr__(self) -> str:
        return str(self)


class Test(DataQualityTest):
    """
    Abstract base class for implementing various tests on DataFrame columns.
    """

    @abstractmethod
    def _test_impl(self, df: DataFrame, col: str, nullable: bool) -> Column:
        """
        Abstract method for implementing the test logic on a specified column.

        Args:
            df (DataFrame): The DataFrame containing the column to test.
            col (str): The name of the column to test.
            nullable (bool): Flag indicating whether the column can contain null values.

        Returns:
            Column: The result of the test as a Spark SQL Column.
        """
        pass

    def test(
        self,
        df: DataFrame,
        col: str,
        primary_key: str,
        nullable: bool,
        test_name: Optional[str] = None,
    ) -> DataFrame:
        """
        Applies the test to the specified column of the DataFrame and returns results in long-format.

        Args:
            df (DataFrame): The DataFrame to test.
            col (str): The name of the column to test.
            primary_key (str): The column name of the primary key.
            nullable (bool): Flag indicating whether the column is allowed to have Null values.
            test_name (Optional[str]): Optional explicit test name, emitted as test_name in long-format.
                Defaults to "{col}__{self.name}".

        Returns:
            DataFrame: A DataFrame with the test results in long-format.
        """
        test_function = self._test_impl(df, col, nullable)
        result_test_name = self.result_test_name(col, test_name)

        # Convert to long-format. The test result is selected directly, so the
        # test name can be any string, also a column name or a name with dots.
        pk_expr = F.col(primary_key)

        select_exprs = [
            pk_expr.alias("primary_key"),
            F.lit(result_test_name).alias("test_name"),
            F.lit(col).alias("test_col"),
            F.col(col).cast(StringType()).alias("test_value"),
            test_function.alias("test_result"),
            F.lit(self.description if self.description else self.name).alias(
                "test_description"
            ),
        ]

        return df.select(*select_exprs)
