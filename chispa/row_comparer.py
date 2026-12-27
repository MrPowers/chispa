from __future__ import annotations

from pyspark.sql import Row

from chispa.number_helpers import isnan


def are_rows_equal(r1: Row, r2: Row) -> bool:
    return r1 == r2


def _nan_safe_deep_equality(left: object, right: object) -> bool:
    if isinstance(left, list) and isinstance(right, list):
        if len(left) != len(right):
            return False
        return all(_nan_safe_deep_equality(left_item, right_item) for left_item, right_item in zip(left, right))
    if isinstance(left, tuple) and isinstance(right, tuple):
        if len(left) != len(right):
            return False
        return all(_nan_safe_deep_equality(left_item, right_item) for left_item, right_item in zip(left, right))
    if isinstance(left, dict) and isinstance(right, dict):
        if left.keys() != right.keys():
            return False
        return all(_nan_safe_deep_equality(left[key], right[key]) for key in left)
    return (left == right) or (isnan(left) and isnan(right))


def _approx_deep_equality(left: object, right: object, precision: float, allow_nan_equality: bool) -> bool:
    # arrays are lists, maps are dicts and structs are Rows (tuples)
    if (isinstance(left, list) and isinstance(right, list)) or (isinstance(left, tuple) and isinstance(right, tuple)):
        if len(left) != len(right):
            return False
        return all(_approx_deep_equality(a, b, precision, allow_nan_equality) for a, b in zip(left, right))
    if isinstance(left, dict) and isinstance(right, dict):
        if left.keys() != right.keys():
            return False
        return all(_approx_deep_equality(left[k], right[k], precision, allow_nan_equality) for k in left)
    if isinstance(left, float) and isinstance(right, float):
        # equal infinities: inf - inf is nan, so check equality first
        if left == right or abs(left - right) <= precision:
            return True
        return allow_nan_equality and isnan(left) and isnan(right)
    return left == right


def are_rows_equal_enhanced(r1: Row | None, r2: Row | None, allow_nan_equality: bool) -> bool:
    if r1 is None and r2 is None:
        return True
    if r1 is None or r2 is None:
        return False
    if allow_nan_equality:
        # compare by position: asDict() keeps only the last of several columns with the same name
        return _nan_safe_deep_equality(r1, r2)
    else:
        return r1 == r2


def are_rows_approx_equal(r1: Row | None, r2: Row | None, precision: float, allow_nan_equality: bool = False) -> bool:
    if r1 is None and r2 is None:
        return True
    if r1 is None or r2 is None:
        return False
    if len(r1) != len(r2):
        return False
    # compare by position: asDict() keeps only the last of several columns with the same name
    return all(_approx_deep_equality(v1, v2, precision, allow_nan_equality) for v1, v2 in zip(r1, r2))
