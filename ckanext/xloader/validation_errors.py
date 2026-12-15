"""Isolated validation error collector and CSV report writer for read-only table loads.

When a chunk fails fast COPY FROM, ``ChunkErrorCollector`` loads that chunk into a
temporary text table and runs a single PostgreSQL pass that inserts valid rows and
collects every data, constraint and Table Designer trigger error. Replace
``ChunkErrorCollector.insert_chunk`` with ``datastore_upsert(collect_errors=True)``
once CKAN PR #9656 is released.
"""

from __future__ import annotations

import csv
import io
import logging
import os
import re
import tempfile
import uuid

from ckanext.datastore.backend.postgres import identifier

log = logging.getLogger(__name__)

VALIDATION_REPORT_FIELDS = ('row', 'column', 'value', 'error')

_QUOTED_VALUE = re.compile(r'(?::\s*"(.*)"\s*$|value\s+"([^"]+)")', re.DOTALL)
_FORMULA_STARTS = ('=', '+', '-', '@', '\t', '\r')
_SIGNED_NUMBER = re.compile(r'^[+-](?:\d+(?:\.\d+)?|\.\d+)$')


def _csv_cell(value):
    """Escape text that Excel would interpret as a formula, while keeping signed numbers readable."""
    text = '' if value is None else str(value)
    if text.startswith(_FORMULA_STARTS) and not _SIGNED_NUMBER.match(text):
        return "'" + text
    return text


class ValidationReportWriter:
    """Streams validation error rows directly to a temporary CSV file on disk."""

    def __init__(self):
        self.path = None
        self._file = None
        self._writer = None

    def __enter__(self):
        return self

    def write(self, error):
        if self._writer is None:
            # UTF-8 with BOM so Excel renders Spanish/Portuguese/French accents cleanly.
            self._file = tempfile.NamedTemporaryFile(
                mode='w', encoding='utf-8-sig', newline='', suffix='.csv', delete=False
            )
            self.path = self._file.name
            self._writer = csv.DictWriter(self._file, fieldnames=VALIDATION_REPORT_FIELDS)
            self._writer.writeheader()
        self._writer.writerow({field: _csv_cell(error.get(field, '')) for field in VALIDATION_REPORT_FIELDS})

    def _close(self):
        if self._file is not None:
            self._file.close()
            self._file = None

    def finish(self):
        self._close()
        return self.path

    def __exit__(self, *args):
        self._close()
        if self.path and os.path.exists(self.path):
            try:
                os.unlink(self.path)
            except OSError:
                log.warning('Could not remove temporary validation report %s', self.path)


class ChunkErrorCollector:
    """In-Postgres fallback for chunks that fail COPY FROM on a DataStore table.

    Caches column types and unique keys for the target table across failing chunks
    of the same load.
    """

    def __init__(self, resource_id):
        self.resource_id = resource_id
        self._col_types = None
        self._unique_keys = None
        self._temp_tables_created = False

    def insert_chunk(self, cursor, chunk, rows_csv):
        """Insert valid rows from ``chunk`` and return ``(rows_loaded, rows_failed, errors)``."""
        if self._col_types is None:
            self._col_types = _column_types(cursor, self.resource_id)
            self._unique_keys = _unique_key_columns(cursor, self.resource_id)

        columns = list(chunk.columns)
        staging_cols = ['_c{}'.format(i) for i in range(len(columns))]
        staging_col_list = ', '.join(staging_cols)
        target_col_list = ', '.join(identifier(col) for col in columns)
        cast_values = ', '.join(
            'CAST(rec.{} AS {})'.format(staging_col, self._col_types[col])
            for staging_col, col in zip(staging_cols, columns)
        )
        tag = '$xloader_{}$'.format(uuid.uuid4().hex)

        if not self._temp_tables_created:
            col_defs = ', '.join('{} text'.format(col) for col in staging_cols)
            cursor.execute(
                'CREATE TEMP TABLE _xloader_staging ('
                '_row_num serial PRIMARY KEY, {}) ON COMMIT DROP'.format(col_defs)
            )
            cursor.execute(
                'CREATE TEMP TABLE _xloader_errors ('
                '_row_num integer NOT NULL, sqlstate text NOT NULL, message text NOT NULL) ON COMMIT DROP'
            )
            self._temp_tables_created = True
        else:
            cursor.execute('TRUNCATE _xloader_staging, _xloader_errors RESTART IDENTITY')

        cursor.copy_expert(
            'COPY _xloader_staging ({cols}) FROM STDIN WITH (FORMAT csv, FORCE_NULL ({cols}))'.format(
                cols=staging_col_list),
            io.StringIO(rows_csv),
        )
        cursor.execute(
            '''
            DO {tag}
            DECLARE
                rec RECORD;
            BEGIN
                FOR rec IN SELECT * FROM _xloader_staging ORDER BY _row_num LOOP
                    BEGIN
                        INSERT INTO {table} ({target_cols})
                        VALUES ({cast_values});
                    EXCEPTION
                        WHEN data_exception
                          OR integrity_constraint_violation
                          OR raise_exception THEN
                            INSERT INTO _xloader_errors (_row_num, sqlstate, message)
                            VALUES (rec._row_num, SQLSTATE, SQLERRM);
                    END;
                END LOOP;
            END
            {tag};
            '''.format(
                tag=tag,
                table=identifier(self.resource_id),
                target_cols=target_col_list,
                cast_values=cast_values,
            )
        )
        staged_select = ', '.join('s.{}'.format(col) for col in staging_cols)
        cursor.execute(
            'SELECT e._row_num, e.sqlstate, e.message, {} '
            'FROM _xloader_errors e '
            'JOIN _xloader_staging s ON s._row_num = e._row_num '
            'ORDER BY e._row_num'.format(staged_select)
        )
        raw_errors = cursor.fetchall()

        errors = []
        for row_num, sqlstate, message, *staged_values in raw_errors:
            file_row = int(chunk.index[row_num - 1]) + 1
            row_values = {
                col: '' if value is None else value
                for col, value in zip(columns, staged_values)
            }
            errors.extend(
                _format_row_errors(
                    file_row, row_values, sqlstate, message, self._col_types, self._unique_keys
                )
            )

        rows_failed = len(raw_errors)
        return len(chunk) - rows_failed, rows_failed, errors


def _column_types(cursor, resource_id):
    cursor.execute(
        '''
        SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = %s
          AND n.nspname = current_schema()
          AND a.attnum > 0
          AND NOT a.attisdropped
        ''',
        (resource_id,),
    )
    return dict(cursor.fetchall())


def _unique_key_columns(cursor, resource_id):
    cursor.execute(
        '''
        SELECT a.attname
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_attribute a
          ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
        WHERE c.relname = %s
          AND n.nspname = current_schema()
          AND i.indisunique
          AND NOT i.indisprimary
        ORDER BY array_position(i.indkey, a.attnum)
        ''',
        (resource_id,),
    )
    return [row[0] for row in cursor.fetchall()]


def _format_row_errors(row_number, row_values, sqlstate, message, col_types, unique_keys):
    """Turn one failing PostgreSQL row error into one or more report entries."""
    if message.startswith('TAB-DELIMITED\t'):
        parts = iter(message.split('\t')[1:])
        return [
            {
                'row': row_number,
                'column': column,
                'value': row_values.get(column, ''),
                'error': problem,
            }
            for column, problem in zip(parts, parts)
        ]
    if sqlstate == '23505':
        pk_cols = [col for col in unique_keys if col in row_values]
        return [{
            'row': row_number,
            'column': ', '.join(pk_cols),
            'value': ', '.join(row_values[col] for col in pk_cols),
            'error': 'Duplicate primary key' if pk_cols else message,
        }]
    if sqlstate.startswith('22'):
        match = _QUOTED_VALUE.search(message)
        bad_value = (match.group(1) if match.group(1) is not None else match.group(2)) if match else ''
        matching_cols = [
            col for col, val in row_values.items()
            if bad_value and val == bad_value and col_types.get(col) != 'text'
        ]
        if not matching_cols and bad_value:
            matching_cols = [
                col for col, val in row_values.items()
                if val == bad_value
            ]
        return [{
            'row': row_number,
            'column': ', '.join(matching_cols),
            'value': bad_value,
            'error': message,
        }]
    return [{
        'row': row_number,
        'column': '',
        'value': '',
        'error': message,
    }]
