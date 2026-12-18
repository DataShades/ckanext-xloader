"""Loading progress recorded on the xloader job."""

from __future__ import annotations

import json
import logging

import sqlalchemy

from . import db

log = logging.getLogger(__name__)

MAX_FIRST_ERRORS = 3
MAX_COLUMN_LENGTH = 64
MAX_COLUMN_BYTES = 128
MAX_ERROR_LENGTH = 200
MAX_ERROR_BYTES = 400


def _json_payload_bytes(value):
    """UTF-8 byte length of value inside a JSON string (excluding surrounding quotes)."""
    return len(json.dumps(value, ensure_ascii=False).encode('utf-8')) - 2


def _truncate(text, max_chars, max_bytes):
    """Trim text so its JSON-encoded UTF-8 byte length stays within Postgres btree bounds."""
    value = (text or '')[:max_chars]
    if _json_payload_bytes(value) <= max_bytes:
        return value
    lo, hi = 0, len(value)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if _json_payload_bytes(value[:mid]) <= max_bytes:
            lo = mid
        else:
            hi = mid - 1
    return value[:lo]


class JobProgress:
    """The progress of a job, saved as its `progress` metadata value."""

    def __init__(self, job_id):
        self.job_id = job_id
        self.file_hash = None
        self.data = {}
        self._rows_processed = 0
        self._bytes_read = 0
        self._bytes_total = None

    def loading(self, total_rows=None, total_bytes=None, validation=False):
        """Rows are being loaded; totals are known for CSV bytes and .dta rows only."""
        self._bytes_total = total_bytes
        self.data = {
            'phase': 'loading',
            'file_hash': self.file_hash,
            'percent': 0 if total_rows or total_bytes else None,
            'rows_loaded': 0,
            'rows_skipped': 0,
            'rows_total': total_rows,
            'errors_count': 0,
            'first_errors': [],
            'validation': validation,
        }
        self._save()

    def bytes_read(self, count):
        """CSV progress: the bytes pandas has read so far."""
        self._bytes_read = count

    def error(self, error):
        """Keeps the first validation errors, with their column and message cut to safe display and index lengths."""
        first_errors = self.data.get('first_errors')
        if first_errors is not None and len(first_errors) < MAX_FIRST_ERRORS:
            first_errors.append({
                'row': error.get('row'),
                'column': _truncate(error.get('column'), MAX_COLUMN_LENGTH, MAX_COLUMN_BYTES),
                'error': _truncate(error.get('error'), MAX_ERROR_LENGTH, MAX_ERROR_BYTES),
            })

    def rows(self, rows_loaded, rows_failed, errors_count):
        """Rows processed so far, including the rows skipped because of validation errors."""
        self._rows_processed = rows_loaded + rows_failed
        self.data.update(
            rows_loaded=rows_loaded,
            rows_skipped=rows_failed,
            errors_count=errors_count,
        )
        self._update_percent()
        self._save()

    def complete(self):
        """The load finished and was committed; only a load that started is marked complete."""
        if self.data.get('phase') != 'loading':
            return
        self.data['phase'] = 'complete'
        if self.data.get('percent') is not None:
            self.data['percent'] = 100
        self._save()

    def keep_last(self, resource_id):
        """The file is in the table already: the result of the load that put it there still counts."""
        if self.job_id is None:
            return
        last = db.get_last_progress(resource_id)
        if last and last.get('file_hash') == self.file_hash:
            self.data = last
            self._save()

    def _update_percent(self):
        if self._bytes_total:
            done, total = self._bytes_read, self._bytes_total
        elif self.data.get('rows_total'):
            done, total = self._rows_processed, self.data['rows_total']
        else:
            return
        self.data['percent'] = min(int(done / total * 100), 99)

    def _save(self):
        if self.job_id is None:
            return
        try:
            db.set_job_metadata(self.job_id, 'progress', self.data)
        except sqlalchemy.exc.SQLAlchemyError as e:
            log.warning('Could not save the progress of job %s: %s', self.job_id, e)
