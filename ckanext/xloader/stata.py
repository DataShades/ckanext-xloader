"""Read the metadata of Stata .dta files: the table designer fields and the resource details."""

from __future__ import annotations

import logging
import re
import struct
from typing import Any

import pyreadstat

from .column_types import TABLE_DESIGNER_TYPES

log = logging.getLogger(__name__)

DATASET = "_dta"

_NOTE = re.compile(r"note\d+")
_NEW_RELEASES = {117: 33, 118: 129, 119: 129}
_OLD_RELEASES = {113: 12, 114: 49, 115: 49}
_OLD_HEADER_SIZE = 109


def read_metadata(filepath: str) -> dict[str, Any]:
    """Read the fields, name, timestamp and description of a .dta file without its rows."""
    _rows, meta = pyreadstat.read_dta(filepath, metadataonly=True)
    labels = dict(zip(meta.column_names, meta.column_labels))
    fields = [
        _field(
            name,
            labels.get(name),
            meta.readstat_variable_types[name],
            meta.original_variable_types.get(name) or "",
            meta.variable_value_labels.get(name),
        )
        for name in meta.column_names
    ]
    try:
        characteristics = read_characteristics(filepath)
    except (struct.error, ValueError) as e:
        log.warning("Skipped the characteristics of the Stata file, which could not be read: %s", e)
        characteristics = []
    return {
        "fields": fields,
        "name": meta.file_label or None,
        "data_timestamp": meta.modification_time.isoformat() if meta.modification_time else None,
        "description": _description(meta.notes, characteristics) or None,
    }


def _field(
    name: str, label: str | None, storage_type: str, display_format: str, value_labels: dict[Any, str] | None
) -> dict[str, Any]:
    if value_labels:
        field = {"id": name, "type": "text", "tdtype": "choice", "tdchoices": list(dict.fromkeys(value_labels.values()))}
    else:
        datastore_type = _datastore_type(storage_type, display_format)
        field = {"id": name, "type": datastore_type, "tdtype": TABLE_DESIGNER_TYPES[datastore_type]}
    if label:
        field["info"] = {"label": label}
    return field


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
