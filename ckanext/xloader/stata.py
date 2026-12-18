"""Read Stata .dta files: the table designer fields and resource details of their metadata, and their rows."""

from __future__ import annotations

import logging
import re
import struct
from typing import Any, Iterator

import numpy as np
import pandas as pd
import pyreadstat

from .column_types import CHUNK_ROWS, TABLE_DESIGNER_TYPES

log = logging.getLogger(__name__)

DATASET = "_dta"

_NOTE = re.compile(r"note\d+")
_NEW_RELEASES = {117: 33, 118: 129, 119: 129}
_OLD_RELEASES = {113: 12, 114: 49, 115: 49}
_OLD_HEADER_SIZE = 109
_EPOCH = np.datetime64("1960-01-01T00:00:00", "ms")
_EXACT_INTEGERS = 2**53


class DtaFile:
    """A .dta file loaded into a read-only table: its column names, the fields of a new table,
    the resource details of its metadata, and its rows."""

    def __init__(self, filepath: str) -> None:
        self.filepath = filepath
        _rows, self._meta = pyreadstat.read_dta(filepath, metadataonly=True)
        self.columns = list(self._meta.column_names)
        self.row_count = self._meta.number_rows
        self.details = _details(filepath, self._meta)

    def fields(self) -> list[dict[str, Any]]:
        """The fields of a new table: Choice where every value has a label, else the Stata type with the labels as notes."""
        labels = dict(zip(self.columns, self._meta.column_labels))
        partly_labelled = self._partly_labelled()
        return [
            _field(
                name,
                labels.get(name),
                self._meta.readstat_variable_types[name],
                self._meta.original_variable_types.get(name) or "",
                self._meta.variable_value_labels.get(name),
                name not in partly_labelled,
            )
            for name in self.columns
        ]

    def rows(self, fields: list[dict[str, Any]]) -> Iterator[pd.DataFrame]:
        """The rows in chunks, as the table of these fields stores them.

        Codes become their label in text columns, such as Choice ones, and stay as they are where they have none.
        Stata days and milliseconds become dates and times, whole numbers lose their decimals,
        and Stata missing values become empty.
        """
        text_columns = {field["id"] for field in fields if field["type"] == "text"}
        meta = self._meta
        for chunk in self._chunks():
            for name in chunk.columns:
                datastore_type = _datastore_type(
                    meta.readstat_variable_types[name], meta.original_variable_types.get(name) or ""
                )
                labels = meta.variable_value_labels.get(name) if name in text_columns else None
                chunk[name] = _values(chunk[name], datastore_type, labels)
            yield chunk

    def _partly_labelled(self) -> set[str]:
        """The columns with value labels that have values without one."""
        value_labels = self._meta.variable_value_labels
        partly_labelled: set[str] = set()
        if not value_labels:
            return partly_labelled
        for chunk in self._chunks(list(value_labels)):
            for name, labels in value_labels.items():
                if not chunk[name].dropna().isin(list(labels)).all():
                    partly_labelled.add(name)
        return partly_labelled

    def _chunks(self, columns: list[str] | None = None) -> Iterator[pd.DataFrame]:
        with pd.read_stata(
            self.filepath, chunksize=CHUNK_ROWS, columns=columns, convert_dates=False, convert_categoricals=False
        ) as reader:
            for chunk in reader:
                # pandas reads the long texts (strL) again for every chunk until it has read the value labels
                reader.value_labels()
                yield chunk


def _details(filepath: str, meta: Any) -> dict[str, str]:
    try:
        characteristics = read_characteristics(filepath)
    except (struct.error, ValueError) as e:
        log.warning("Skipped the characteristics of the Stata file, which could not be read: %s", e)
        characteristics = []
    details = {
        "name": meta.file_label,
        "data_timestamp": meta.modification_time.isoformat() if meta.modification_time else None,
        "description": _description(meta.notes, characteristics),
    }
    return {key: value for key, value in details.items() if value}


def _values(column: pd.Series, datastore_type: str, labels: dict[Any, str] | None) -> pd.Series:
    if labels:
        return _whole_numbers(column).astype(object).map(lambda value: labels.get(value, value), na_action="ignore")
    if datastore_type == "date":
        return _stata_times(column, "D")
    if datastore_type == "timestamp":
        return _stata_times(column, "ms")
    return _whole_numbers(column)


def _stata_times(column: pd.Series, unit: str) -> pd.Series:
    """Stata days or milliseconds since 1960 as times, also past the years that pandas supports in nanoseconds."""
    values = column.to_numpy(dtype="float64", na_value=np.nan)
    times = _EPOCH + np.nan_to_num(values).astype("int64").astype(f"timedelta64[{unit}]")
    return pd.Series(np.where(np.isnan(values), np.datetime64("NaT"), times), index=column.index)


def _whole_numbers(column: pd.Series) -> pd.Series:
    """Decimal numbers that are all whole as integers, as Stata integers with missing values are read as decimals."""
    if column.dtype.kind != "f":
        return column
    values = column.dropna()
    if ((values % 1 == 0) & (values.abs() < _EXACT_INTEGERS)).all():
        return column.astype("Int64")
    return column


def _field(
    name: str,
    label: str | None,
    storage_type: str,
    display_format: str,
    value_labels: dict[Any, str] | None,
    fully_labelled: bool,
) -> dict[str, Any]:
    info = {"label": label} if label else {}
    if value_labels and fully_labelled:
        field = {"id": name, "type": "text", "tdtype": "choice", "tdchoices": list(dict.fromkeys(value_labels.values()))}
    else:
        datastore_type = _datastore_type(storage_type, display_format)
        field = {"id": name, "type": datastore_type, "tdtype": TABLE_DESIGNER_TYPES[datastore_type]}
        if value_labels:
            info["notes"] = "; ".join(f"{_label_code(code)} = {text}" for code, text in value_labels.items())
    if info:
        field["info"] = info
    return field


def _label_code(code: Any) -> str:
    """A value label's code as Stata shows it: pyreadstat gives the letter of an extended missing value such as .a."""
    return f".{code}" if isinstance(code, str) else str(code)


def _datastore_type(storage_type: str, display_format: str) -> str:
    """The datastore type of a Stata storage type and display format."""
    display_format = display_format.replace("%-", "%", 1)
    if display_format.startswith(("%td", "%d")):
        return "date"
    if display_format.startswith(("%tc", "%tC")):
        return "timestamp"
    if storage_type == "string":
        return "text"
    if storage_type.startswith("int"):
        return "int8"
    return "numeric"


def _description(notes: list[str], characteristics: list[tuple[str, str, str]]) -> str:
    lines = [f"- {variable}[{name}]: {value}" for variable, name, value in characteristics]
    return "\n\n".join([*notes, "\n".join(lines)] if lines else notes)


def read_characteristics(filepath: str) -> list[tuple[str, str, str]]:
    """Read the characteristics of a .dta file as (variable, name, value), `_dta` for the dataset's own.

    Neither pyreadstat nor pandas reads them. The dataset notes, which pyreadstat
    reads, and the note counters are left out.
    """
    with open(filepath, "rb") as file:
        if file.read(11) == b"<stata_dta>":
            entries = _new_characteristics(file)
        else:
            entries = _old_characteristics(file)
    return [
        (variable, name, value)
        for variable, name, value in entries
        if name != "note0" and not (variable == DATASET and _NOTE.fullmatch(name))
    ]


def _new_characteristics(file: Any) -> list[tuple[str, str, str]]:
    """Stata 13 and later (releases 117 to 119): tagged sections found through the file's map."""
    header = file.read(2048)
    release = int(header[header.index(b"<release>") + 9:][:3])
    if release not in _NEW_RELEASES:
        return []
    order = "<" if b"<byteorder>LSF" in header else ">"
    map_start = 11 + header.index(b"<map>") + 5
    file.seek(map_start + 8 * 8)
    file.seek(struct.unpack(order + "Q", file.read(8))[0] + len(b"<characteristics>"))
    encoding = "utf-8" if release >= 118 else "latin-1"

    entries = []
    while file.read(4) == b"<ch>":
        (length,) = struct.unpack(order + "I", file.read(4))
        entries.append(_entry(file.read(length), _NEW_RELEASES[release], encoding))
        file.read(len(b"</ch>"))
    return entries


def _old_characteristics(file: Any) -> list[tuple[str, str, str]]:
    """Stata 8 to 12 (releases 113 to 115): expansion fields after the variable labels."""
    file.seek(0)
    release, byteorder = file.read(2)
    if release not in _OLD_RELEASES:
        return []
    order = ">" if byteorder == 1 else "<"
    file.seek(4)
    (variables,) = struct.unpack(order + "H", file.read(2))
    descriptors = variables * (1 + 33 + _OLD_RELEASES[release] + 33 + 81) + 2 * (variables + 1)
    file.seek(_OLD_HEADER_SIZE + descriptors)

    entries = []
    while True:
        kind, length = struct.unpack(order + "bi", file.read(5))
        if kind == 0 and length == 0:
            return entries
        record = file.read(length)
        if kind == 1:
            entries.append(_entry(record, 33, "latin-1"))


def _entry(data: bytes, name_length: int, encoding: str) -> tuple[str, str, str]:
    variable, name, value = data[:name_length], data[name_length:2 * name_length], data[2 * name_length:]
    return tuple(part.split(b"\0", 1)[0].decode(encoding, "replace") for part in (variable, name, value))
