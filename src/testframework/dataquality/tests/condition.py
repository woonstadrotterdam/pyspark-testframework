from pyspark.sql import Column, DataFrame

from testframework.dataquality._base import Test
from testframework.utils.decorators import account_for_nullable


class Condition(Test):
    """
    Returns True if a boolean condition is True for the row.

    The condition can use more than one column of the same row, for example
    `F.col("living_area") <= F.col("total_area")`.

    The column given to `DataFrameTester.test(col=...)` is the main column of the test:
    its name goes to `test_col` and to the test name `{col}__{name}`, its value goes to
    `test_value`, and `nullable` applies to it.

    If the condition gives null for a row where the main column is not null, the test
    fails for that row. Use `filter_rows` to leave such rows out.

    Two `Condition` tests on the same column with the default name both get the test
    name `{col}__Condition`. Give each test its own `name` to keep them apart.

    Args:
        condition (Column): A boolean pyspark Column expression.
        name (str): Name of the test (default: "Condition").

    Raises:
        TypeError: If condition is not a pyspark Column.
    """

    def __init__(self, *, condition: Column, name: str = "Condition") -> None:
        if not isinstance(condition, Column):
            raise TypeError(
                f"condition must be a pyspark Column, but is: {type(condition)}"
            )
        super().__init__(name=name)
        self.condition = condition

    @account_for_nullable
    def _test_impl(self, df: DataFrame, col: str, nullable: bool) -> Column:
        return self.condition

    def __str__(self) -> str:
        return f"{self.name}(condition={self.condition})"

    def __repr__(self) -> str:
        return f"{self.name}(condition={self.condition})"
