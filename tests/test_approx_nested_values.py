from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from chispa import DataFramesNotEqualError, assert_approx_df_equality


def describe_assert_approx_df_equality_with_nested_values():
    nested_cases = [
        ("array<double>", [1.0], [1.01], [1.5]),
        ("struct<x:double>", (1.0,), (1.01,), (1.5,)),
        ("map<string,double>", {"k": 1.0}, {"k": 1.01}, {"k": 1.5}),
        ("array<struct<x:map<string,double>>>", [({"k": 1.0},)], [({"k": 1.01},)], [({"k": 1.5},)]),
    ]

    @pytest.mark.parametrize("data_type,value,close,far", nested_cases)
    def it_applies_precision_to_nested_floats(spark: SparkSession, data_type, value, close, far):
        schema = f"col {data_type}"
        df1 = spark.createDataFrame([(value,)], schema)
        assert_approx_df_equality(df1, spark.createDataFrame([(close,)], schema), 0.1)
        with pytest.raises(DataFramesNotEqualError):
            assert_approx_df_equality(df1, spark.createDataFrame([(far,)], schema), 0.1)

    @pytest.mark.parametrize(
        "data_type,value,other",
        [
            ("array<double>", [1.0], [1.0, 1.0]),
            ("array<double>", [1.0], [None]),
            ("array<double>", [1.0], None),
            ("map<string,double>", {"a": 1.0}, {"b": 1.0}),
            ("struct<x:double,y:string>", (1.0, "a"), (1.0, "b")),
        ],
    )
    def it_still_raises_for_other_nested_differences(spark: SparkSession, data_type, value, other):
        schema = f"col {data_type}"
        df1 = spark.createDataFrame([(value,)], schema)
        df2 = spark.createDataFrame([(other,)], schema)
        with pytest.raises(DataFramesNotEqualError):
            assert_approx_df_equality(df1, df2, 0.1)

    def it_handles_nan_and_infinity_inside_nested_values(spark: SparkSession):
        schema = "col array<double>"
        nans = spark.createDataFrame([([float("nan")],)], schema)
        infs = spark.createDataFrame([([float("inf")],)], schema)
        assert_approx_df_equality(infs, infs, 0.1)
        assert_approx_df_equality(nans, nans, 0.1, allow_nan_equality=True)
        with pytest.raises(DataFramesNotEqualError):
            assert_approx_df_equality(nans, nans, 0.1)
        with pytest.raises(DataFramesNotEqualError):
            assert_approx_df_equality(nans, infs, 0.1, allow_nan_equality=True)

    @pytest.mark.parametrize(
        "data_type,wrap",
        [
            ("array<double>", lambda x: [x]),
            ("struct<x:double>", lambda x: (x,)),
            ("array<struct<x:double>>", lambda x: [(x,)]),
        ],
    )
    def it_ignores_row_order_for_close_nested_floats(spark: SparkSession, data_type, wrap):
        schema = f"col {data_type}"
        values = [1.0, 2.0, 3.0, 4.0, 5.0]
        df1 = spark.createDataFrame([(wrap(x),) for x in values], schema)
        close = spark.createDataFrame([(wrap(x + 0.01),) for x in reversed(values)], schema)
        assert_approx_df_equality(df1, close, 0.1, ignore_row_order=True)
        with pytest.raises(DataFramesNotEqualError):
            assert_approx_df_equality(df1, close, 0.1)
        far = spark.createDataFrame([(wrap(x),) for x in [5.0, 4.0, 3.5, 2.0, 1.0]], schema)
        with pytest.raises(DataFramesNotEqualError):
            assert_approx_df_equality(df1, far, 0.1, ignore_row_order=True)

    def it_ignores_row_order_with_nulls_and_nan_in_nested_values(spark: SparkSession):
        schema = "col struct<x:double,y:string>"
        nan = float("nan")
        df1 = spark.createDataFrame([((1.0, "a"),), ((nan, "b"),), (None,), ((None, "c"),), ((3.0, "d"),)], schema)
        df2 = spark.createDataFrame([((3.01, "d"),), ((None, "c"),), ((nan, "b"),), ((1.01, "a"),), (None,)], schema)
        assert_approx_df_equality(df1, df2, 0.1, allow_nan_equality=True, ignore_row_order=True)
