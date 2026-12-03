# encoding: utf-8

import pytest

from ckanext.xloader import column_types


def test_read_csv_types_takes_the_most_general_type_of_the_chunks(tmp_path, monkeypatch):
    monkeypatch.setattr(column_types, "_CHUNK_ROWS", 1)
    path = tmp_path / "survey.csv"
    path.write_text(
        "Household survey 2024\n"
        "count;share;flag;code;empty;switch\n"
        "1;1.5;true;NA;;1\n"
        ";2;false;7;;true\n"
        "3;;TRUE;8;;0\n"
    )

    assert column_types.read_csv_types(str(path), "utf-8", ";", 1, 6) == [
        "int8", "numeric", "boolean", "text", "text", "text"
    ]


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_read_csv_types_finds_standard_dates(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(column_types, "_CHUNK_ROWS", chunk_rows)
    path = tmp_path / "dates.csv"
    path.write_text(
        "day,moment,mixed,slashes,impossible\n"
        "2020-01-31,2020-01-31,2020-01-31,01/02/2020,2020-02-30\n"
        "2021-06-01,2021-06-01 09:00:00,later,02/01/2020,2020-03-01\n"
        ",2021-06-01T09:30:00,,,\n"
    )

    assert column_types.read_csv_types(str(path), "utf-8", ",", 0, 5) == [
        "date", "timestamp", "text", "text", "text"
    ]


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_read_csv_types_keeps_codes_with_leading_zeros_as_text(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(column_types, "_CHUNK_ROWS", chunk_rows)
    path = tmp_path / "codes.csv"
    path.write_text(
        "country_code,ubigeo,zero,share,padded\n"
        "032,150101,0,0.5, 032\n"
        "100,010101,5,1.25,7\n"
    )

    assert column_types.read_csv_types(str(path), "utf-8", ",", 0, 5) == ["text", "text", "int8", "numeric", "text"]
