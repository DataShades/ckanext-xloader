"""Read CSV files with pandas, their rows in chunks and their column types, and the table designer types."""

from __future__ import annotations

import codecs
from dataclasses import dataclass
from typing import Any, Iterator

import pandas as pd
from pandas.io.common import infer_compression

from .job_exceptions import LoaderError

TABLE_DESIGNER_TYPES = {
    "text": "text",
    "numeric": "numeric",
    "int8": "integer",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamp",
}

CHUNK_ROWS = 10_000
_FALLBACK_ENCODING = "cp1252"
_FALLBACK_ERRORS = "xloader_fallback_encoding"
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


@dataclass
class CsvLayout:
    """How to read a CSV file: its encoding and delimiter, the place of its header among the rows
    with values, its number of header cells, the positions of the ones with a name, and whether
    spaces after the delimiter were ignored when locating the header."""

    encoding: str
    delimiter: str
    header_row: int
    width: int
    named: list[int]
    skip_initial_space: bool = False


def _decode_as_fallback(error: UnicodeDecodeError) -> tuple[str, int]:
    return error.object[error.start:error.end].decode(_FALLBACK_ENCODING), error.end


codecs.register_error(_FALLBACK_ERRORS, _decode_as_fallback)


def read_csv_types(filepath: str, layout: CsvLayout) -> list[str]:
    """The datastore type of each named column of a CSV file.

    pandas reads the file as text in chunks, and a column takes the most general type of its chunks:
    text when they disagree or the column has no values. Only empty cells count as missing,
    so words such as "NA" make a column text, as the database cannot load them as numbers.
    Numbers with a leading zero, such as the code 032, keep the column text so that the zero stays.
    Dates count only in the standard forms 2020-01-31 and 2020-01-31 08:30:00,
    as other forms such as 01/02/2020 are ambiguous.
    """
    found: list[set[str]] = [set() for _ in layout.named]
    for chunk in _read_chunks(filepath, layout):
        for index, (_name, column) in enumerate(chunk.items()):
            if column.notna().any():
                found[index].add(_type(column.dropna()))
    return [_most_general(types) for types in found]


def read_csv_rows(
    filepath: str,
    layout: CsvLayout,
    columns: list[str],
    strip: list[str],
    on_progress=None,
) -> Iterator[pd.DataFrame]:
    """The rows of a CSV file as text, in chunks of its named columns, called `columns`.

    The cells of the `strip` columns lose their leading and trailing spaces, and cells left empty are missing.
    """
    for chunk in _read_chunks(filepath, layout, on_progress):
        chunk = chunk.set_axis(columns, axis=1)
        for name in strip:
            stripped = chunk[name].str.strip()
            chunk[name] = stripped.where(stripped != "")
        yield chunk


def _read_chunks(filepath: str, layout: CsvLayout, on_progress=None) -> Iterator[pd.DataFrame]:
    """The rows after the header in chunks of the named columns, as text, as xloader reads CSV files.

    Rows without values are skipped. Only empty cells are missing, and bytes the file's encoding
    cannot read are read as Windows-1252. A column without a name is skipped when it is empty
    and refuses the file when it has values, as does a row with more cells than the header.
    """
    unnamed = [index for index in range(layout.width) if index not in layout.named]
    to_skip = layout.header_row + 1
    with open(filepath, "rb") as raw_file, pd.read_csv(
        raw_file,
        sep=layout.delimiter,
        header=None,
        names=range(layout.width),
        index_col=False,
        encoding=layout.encoding,
        encoding_errors=_FALLBACK_ERRORS,
        compression=infer_compression(filepath, "infer"),
        dtype=str,
        keep_default_na=False,
        na_values=[""],
        skip_blank_lines=False,
        low_memory=True,
        chunksize=CHUNK_ROWS,
    ) as chunks:
        try:
            for chunk in chunks:
                if on_progress is not None:
                    on_progress(raw_file.tell())
                if to_skip:
                    chunk = chunk[~_is_header_blank(chunk, layout.skip_initial_space)]
                    skipped = min(to_skip, len(chunk))
                    chunk, to_skip = chunk.iloc[skipped:], to_skip - skipped
                    if to_skip or chunk.empty:
                        continue
                chunk = chunk[~_is_whitespace_only(chunk)]
                if chunk.empty:
                    continue
                filled = [index for index in unnamed if chunk[index].notna().any()]
                if filled:
                    raise LoaderError("Column {} has values but no name in the header".format(filled[0] + 1))
                yield chunk[layout.named]
        except pd.errors.ParserError as e:
            raise LoaderError("Could not read the CSV file: {}".format(e))


def _is_header_blank(chunk: pd.DataFrame, skip_initial_space: bool) -> pd.Series:
    if skip_initial_space:
        return chunk.apply(lambda col: col.fillna("").str.lstrip(" ") == "").all(axis=1)
    return chunk.isna().all(axis=1)


def _is_whitespace_only(chunk: pd.DataFrame) -> pd.Series:
    return chunk.apply(lambda col: col.fillna("").str.strip() == "").all(axis=1)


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
