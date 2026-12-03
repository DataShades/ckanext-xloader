"""The column types of the tables xloader makes: read by pandas for CSV files, and their table designer types."""

from __future__ import annotations

from typing import Any

import pandas as pd

TABLE_DESIGNER_TYPES = {
    "text": "text",
    "numeric": "numeric",
    "int8": "integer",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamp",
}

_CHUNK_ROWS = 100_000
_BOOLEANS = {"True", "TRUE", "true", "False", "FALSE", "false"}
_LEADING_ZERO = r"\s*[-+]?0\d"
_DATE_FORMAT = "%Y-%m-%d"
_TIMESTAMP_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S")
_WIDER_TYPES = {frozenset({"int8", "numeric"}): "numeric", frozenset({"date", "timestamp"}): "timestamp"}


def add_table_designer_types(fields: list[dict[str, Any]]) -> None:
    """Give each field without a table designer type the one of its datastore type.

    Table Designer requires it for its resources and drops it for the others.
    """
    for field in fields:
        field.setdefault("tdtype", TABLE_DESIGNER_TYPES.get(field["type"], "text"))


def read_csv_types(filepath: str, encoding: str, delimiter: str, header_row: int, column_count: int) -> list[str]:
    """The datastore type of each of the first `column_count` columns of a CSV file.

    pandas reads the file as text in chunks, and a column takes the most general type of its chunks:
    text when they disagree or the column has no values. Only empty cells count as missing,
    so words such as "NA" make a column text, as the database cannot load them as numbers.
    Numbers with a leading zero, such as the code 032, keep the column text so that the zero stays.
    Dates count only in the standard forms 2020-01-31 and 2020-01-31 08:30:00,
    as other forms such as 01/02/2020 are ambiguous.
    """
    found: list[set[str]] = [set() for _ in range(column_count)]
    with pd.read_csv(
        filepath,
        sep=delimiter,
        header=header_row,
        index_col=False,
        encoding=encoding,
        encoding_errors="replace",
        dtype=str,
        keep_default_na=False,
        na_values=[""],
        low_memory=True,
        chunksize=_CHUNK_ROWS,
    ) as chunks:
        for chunk in chunks:
            for index, (_name, column) in enumerate(chunk.iloc[:, :column_count].items()):
                if column.notna().any():
                    found[index].add(_type(column.dropna()))
    return [_most_general(types) for types in found]


def _type(values: pd.Series) -> str:
    if values.isin(_BOOLEANS).all():
        return "boolean"
    numbers = pd.to_numeric(values, errors="coerce")
    if numbers.notna().all():
        if values.str.match(_LEADING_ZERO).any():
            return "text"
        return "int8" if numbers.dtype.kind == "i" else "numeric"
    dates = _matches(values, _DATE_FORMAT)
    if dates.all():
        return "date"
    timestamps = dates | _matches(values, _TIMESTAMP_FORMATS[0]) | _matches(values, _TIMESTAMP_FORMATS[1])
    return "timestamp" if timestamps.all() else "text"


def _matches(values: pd.Series, date_format: str) -> pd.Series:
    return pd.to_datetime(values, format=date_format, errors="coerce").notna()


def _most_general(types: set[str]) -> str:
    if len(types) == 1:
        return types.pop()
    return _WIDER_TYPES.get(frozenset(types), "text")
