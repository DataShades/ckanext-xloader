# encoding: utf-8

import logging

import pandas as pd
import pytest

from ckanext.xloader import column_types, loader
from ckanext.xloader.job_exceptions import LoaderError


def layout(width, header_row=0, delimiter=","):
    return column_types.CsvLayout("utf-8", delimiter, header_row, width, list(range(width)))


def loaded(chunks):
    """The rows of the chunks, with None for missing cells."""
    rows = pd.concat(list(chunks))
    return rows.astype(object).where(rows.notna(), None).to_dict("records")


def test_read_csv_types_takes_the_most_general_type_of_the_chunks(tmp_path, monkeypatch):
    monkeypatch.setattr(column_types, "CHUNK_ROWS", 1)
    path = tmp_path / "survey.csv"
    path.write_text(
        "Household survey 2024\n"
        "count;share;flag;code;empty;switch\n"
        "1;1.5;true;NA;;1\n"
        ";2;false;7;;true\n"
        "3;;TRUE;8;;0\n"
    )

    assert column_types.read_csv_types(str(path), layout(6, header_row=1, delimiter=";")) == [
        "int8", "numeric", "boolean", "text", "text", "text"
    ]


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_read_csv_types_finds_standard_dates(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(column_types, "CHUNK_ROWS", chunk_rows)
    path = tmp_path / "dates.csv"
    path.write_text(
        "day,moment,mixed,slashes,impossible\n"
        "2020-01-31,2020-01-31,2020-01-31,01/02/2020,2020-02-30\n"
        "2021-06-01,2021-06-01 09:00:00,later,02/01/2020,2020-03-01\n"
        ",2021-06-01T09:30:00,,,\n"
    )

    assert column_types.read_csv_types(str(path), layout(5)) == [
        "date", "timestamp", "text", "text", "text"
    ]


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_read_csv_types_keeps_codes_with_leading_zeros_as_text(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(column_types, "CHUNK_ROWS", chunk_rows)
    path = tmp_path / "codes.csv"
    path.write_text(
        "country_code,ubigeo,zero,share,padded\n"
        "032,150101,0,0.5, 032\n"
        "100,010101,5,1.25,7\n"
    )

    assert column_types.read_csv_types(str(path), layout(5)) == ["text", "text", "int8", "numeric", "text"]


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_csv_file_skips_rows_and_unnamed_columns_without_values(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(column_types, "CHUNK_ROWS", chunk_rows)
    path = tmp_path / "excel.csv"
    path.write_text(
        ",,,,\n"
        "Household survey,,,,\n"
        "count,,code,flag,\n"
        "1,,x,true,\n"
        ",,,,\n"
        "2,,y,false,\n"
    )
    csv_file = loader.CsvFile(str(path), "csv", logging.getLogger(__name__))
    fields = csv_file.fields()

    assert [(f["id"], f["type"]) for f in fields] == [("count", "int8"), ("code", "text"), ("flag", "boolean")]
    assert loaded(csv_file.rows(fields)) == [
        {"count": "1", "code": "x", "flag": "true"},
        {"count": "2", "code": "y", "flag": "false"},
    ]


@pytest.mark.parametrize("content, message", [
    ("count,,code\n1,2,x\n", "Column 2 has values but no name in the header"),
    ("count,code\n1,x\n2,y,z\n", "Could not read the CSV file"),
])
def test_csv_file_with_values_outside_the_header_is_refused(tmp_path, content, message):
    path = tmp_path / "survey.csv"
    path.write_text(content)
    csv_file = loader.CsvFile(str(path), "csv", logging.getLogger(__name__))

    with pytest.raises(LoaderError, match=message):
        loaded(csv_file.rows(csv_file.fields()))


def test_csv_rows_strip_the_columns_that_ask_for_it(tmp_path):
    path = tmp_path / "survey.csv"
    path.write_text("name,code\n Ana , 032 \n   ,7\n")

    rows = column_types.read_csv_rows(str(path), layout(2), ["name", "code"], ["name"])

    assert loaded(rows) == [{"name": "Ana", "code": " 032 "}, {"name": None, "code": "7"}]


def test_csv_bytes_the_encoding_cannot_read_are_read_as_windows_1252(tmp_path):
    path = tmp_path / "places.csv"
    path.write_bytes("place\nCaf\u00e9\n".encode("utf-8") + "Caf\u00e9\n".encode("cp1252"))

    rows = column_types.read_csv_rows(str(path), layout(1), ["place"], [])

    assert loaded(rows) == [{"place": "Caf\u00e9"}, {"place": "Caf\u00e9"}]


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_csv_file_skips_whitespace_only_lines_and_keeps_line_numbers(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(column_types, "CHUNK_ROWS", chunk_rows)
    path = tmp_path / "spaces.csv"
    path.write_text("x,y\n1,2\n   \n   ,  \n3,4\n")
    csv_file = loader.CsvFile(str(path), "csv", logging.getLogger(__name__))
    fields = csv_file.fields()

    assert [(f["id"], f["type"]) for f in fields] == [("x", "int8"), ("y", "int8")]
    chunks = list(csv_file.rows(fields))
    combined = pd.concat(chunks)
    assert list(combined.index) == [1, 4]
    assert loaded(chunks) == [{"x": "1", "y": "2"}, {"x": "3", "y": "4"}]


@pytest.mark.parametrize("chunk_rows", [1, 100])
@pytest.mark.parametrize("content, expected", [
    (
        "   ,,\na,b,c\n1,2,3\n4,5,6\n",
        [{"a": "1", "b": "2", "c": "3"}, {"a": "4", "b": "5", "c": "6"}],
    ),
    (
        " , \na,b\n1,2\n3,4\n",
        [{"a": "1", "b": "2"}, {"a": "3", "b": "4"}],
    ),
    (
        "\n   ,,\na,b,c\n1,2,3\n   \n4,5,6\n",
        [{"a": "1", "b": "2", "c": "3"}, {"a": "4", "b": "5", "c": "6"}],
    ),
])
def test_csv_file_with_blank_looking_row_above_header_keeps_all_data_rows(tmp_path, monkeypatch, chunk_rows, content, expected):
    monkeypatch.setattr(column_types, "CHUNK_ROWS", chunk_rows)
    path = tmp_path / "header_spaces.csv"
    path.write_text(content)
    csv_file = loader.CsvFile(str(path), "csv", logging.getLogger(__name__))
    fields = csv_file.fields()

    assert [f["type"] for f in fields] == ["int8"] * len(fields)
    assert loaded(csv_file.rows(fields)) == expected
