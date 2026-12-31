from collections.abc import Sequence

import pandas as pd
from pandas.api.types import union_categoricals


def reset_categorical_index(df: pd.DataFrame) -> pd.DataFrame:
    """Reset index cleanly (including CategoricalIndex columns)."""
    return df.reset_index()


def concat_frames(
    frames: Sequence[pd.DataFrame],
    merge_categories: bool = True,
    ignore_index: bool = True,
) -> pd.DataFrame:
    """Concatenate DataFrames while preserving unified category dtypes."""
    valid = [frame for frame in frames if frame is not None]
    if not valid:
        return pd.DataFrame()
    if len(valid) == 1:
        result = valid[0].copy()
        return result.reset_index(drop=True) if ignore_index else result

    working = [frame.copy() for frame in valid]
    if merge_categories:
        all_cols = list(dict.fromkeys(col for frame in working for col in frame.columns))
        for col in all_cols:
            present = [frame for frame in working if col in frame.columns]
            if present and all(
                isinstance(frame[col].dtype, pd.CategoricalDtype) for frame in present
            ):
                unified = union_categoricals(
                    [frame[col] for frame in present], sort_categories=True
                )
                categories = unified.categories
                for frame in present:
                    frame[col] = frame[col].cat.set_categories(categories)

    return pd.concat(working, ignore_index=ignore_index)


def df_append(
    df1: pd.DataFrame,
    df2: pd.DataFrame | None,
    merge_categories: bool = False,
    ignore_index: bool = False,
) -> pd.DataFrame:
    """Append df2 onto df1, retaining unified category dtypes when requested."""
    if df2 is None:
        return df1
    return concat_frames([df1, df2], merge_categories=merge_categories, ignore_index=ignore_index)
