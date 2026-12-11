from dataclasses import dataclass
from typing import List, Optional  # 3.8

import os
import csv
import json
import time
import requests
from datetime import datetime
from importlib.metadata import version
from pywaybackup.Url import Url
from pywaybackup.db import Database, waybackup_snapshots, select
from pywaybackup.Verbosity import Verbosity as vb, Progressbar
from pywaybackup.Exception import Exception as ex
from pywaybackup.helper import parse_retry_after

# Rows requested per CDX page. Small pages keep each response short-lived, so a stalled or
# dropped connection only costs one page instead of the whole index.
CDX_PAGE_SIZE = 250
# Pages that are too slow for the gateway (504, cut-off or timed-out responses) are retried with
# half the rows, down to this size. After CDX_GROW_AFTER good pages the size doubles back up.
CDX_MIN_PAGE_SIZE = 50
CDX_GROW_AFTER = 3
# The CDX server is throttled much harder than snapshot downloads, so it has its own, slower
# pacing - independent of --delay/--wait, which keep applying to the downloads only.
# Pause between two page requests.
CDX_PAGE_DELAY = 30
# First backoff pause after a failed page; doubles with every further attempt.
CDX_BACKOFF_BASE = 30
# Upper bound for a single backoff pause (also caps Retry-After).
CDX_MAX_BACKOFF = 600
# Attempts per page before the query is given up (30+60+120+240+480+600+600s = ~35 min of retrying).
CDX_MAX_ATTEMPTS = 8
# connect / read timeout for a page request
CDX_TIMEOUT = (30, 180)
CDX_FIELDS = ["timestamp", "digest", "mimetype", "statuscode", "original"]


@dataclass
class CDXquery:
    """
    Represents a query configuration for CDXfile.
    Validates the given parameters and sets the query-url.
    """

    url: str
    range: int = None
    start: int = None
    end: int = None
    limit: int = None
    explicit: bool = False
    filter_filetype: Optional[List[str]] = None  # 3.8
    filter_statuscode: Optional[List[str]] = None  # 3.8
    # filter_filetype: List[str] = None # 3.9+
    # filter_statuscode: List[str] = None # 3.9+

    def __post_init__(self):
        url = Url(self.url)
        self.domain, self.subdir, self.filename = url.domain_raw, url.subdir, url.filename_raw
        self.query_url = self._build_query()

    def _build_query(self):
        if self.range:
            period = f"&from={datetime.now().year - self.range}"
        else:
            period = ""
            if self.start:
                period += f"&from={self.start}"
            if self.end:
                period += f"&to={self.end}"

        cdx_url = self.domain or ""

        if self.subdir:
            cdx_url += f"/{self.subdir}"
        if self.filename:
            cdx_url += f"/{self.filename}"
        if not self.explicit:
            cdx_url += "/*"

        filter_statuscode = (
            f"&filter=statuscode:({'|'.join(self.filter_statuscode)})$" if self.filter_statuscode else ""
        )
        filter_filetype = f"&filter=original:.*\\.({'|'.join(self.filter_filetype)})$" if self.filter_filetype else ""

        return (
            f"https://web.archive.org/cdx/search/cdx?"
            f"output=json"
            f"&url={cdx_url}{period}"
            f"&fl={','.join(CDX_FIELDS)}"
            f"{filter_filetype}"
            f"{filter_statuscode}"
        )

    @property
    def max_rows(self) -> Optional[int]:
        """
        int | None: Total number of rows the user asked for (`--limit`), None for no cap.
        """
        if isinstance(self.limit, bool) or not isinstance(self.limit, int) or self.limit <= 0:
            return None
        return self.limit

    def page_url(self, page_size: int, resume_key: Optional[str] = None) -> str:
        """
        Build the url for one page of the query, continuing after `resume_key` if given.

        The CDX server appends a resumption key to every page that is not the last one
        (`showResumeKey=true`), which is handed back to fetch the next page.
        """
        url = f"{self.query_url}&limit={page_size}&showResumeKey=true"
        if resume_key:
            url += f"&resumeKey={requests.utils.quote(resume_key, safe='')}"
        return url


class File:
    def __init__(self, filepath: str):
        self.filepath = filepath
        self._new = None
        self._file_handler = None
        self._file_writer = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._close()

    def _open(self, mode: str):
        if not self._file_handler:
            self._file_handler = open(self.filepath, mode, encoding="utf-8", newline="")

    def _close(self):
        if self._file_handler and not self._file_handler.closed:
            self._file_handler.close()
        self._file_handler = None

    def create(self):
        if not os.path.exists(self.filepath):
            vb.write(verbose=None, content=f"\nCreating new {self.__class__.__name__}")
            open(self.filepath, "a").close()
            self._new = True
        else:
            vb.write(verbose=None, content=f"\nExisting {self.__class__.__name__} found")
            self._new = False

    def remove(self):
        if os.path.exists(self.filepath):
            os.remove(self.filepath)

    @property
    def file(self):
        if os.path.exists(self.filepath):
            return True
        return False


class CDXfile(File):
    def __init__(self, filepath: str):
        super().__init__(filepath=filepath)
        self._cdxquery = None

    def __iter__(self):
        self._open(mode="r")
        return iter(self._file_handler)

    def request_snapshots(self, query: CDXquery) -> bool:
        """
        Fetch the CDX index for `query` into the cdx file, page by page.

        Small pages keep every request short, so a stalled or dropped connection only costs
        one page. Pages are spaced by CDX_PAGE_DELAY seconds; a failed page is retried with
        exponential backoff from CDX_BACKOFF_BASE, honouring Retry-After.
        The file keeps the json-lines layout of the CDX server (header row, one row per line).

        Returns:
            bool: True if the cdx file is complete, False otherwise (the file is removed).
        """
        if not self._new:
            return True

        session = requests.Session()
        session.headers.update(
            {"User-Agent": f"bitdruid-python-wayback-downloader/{version('pywaybackup')}", "Accept": "application/json"}
        )
        max_rows = query.max_rows
        rows_total, resume_key = 0, None
        page_size, good_pages = CDX_PAGE_SIZE, 0
        progress = Progressbar(unit=" rows", desc="download cdx".ljust(15))
        complete = False
        try:
            with open(self.filepath, "w", encoding="utf-8") as f:
                f.write("[" + json.dumps(CDX_FIELDS, separators=(",", ":")))
                while max_rows is None or rows_total < max_rows:
                    remaining = None if max_rows is None else max_rows - rows_total
                    rows, next_key, used_size = self._fetch_page(session, query, resume_key, page_size, remaining)
                    # shrink to what worked; grow back after a few good pages
                    good_pages = good_pages + 1 if used_size == page_size else 0
                    page_size = used_size
                    if good_pages >= CDX_GROW_AFTER and page_size < CDX_PAGE_SIZE:
                        page_size, good_pages = min(CDX_PAGE_SIZE, page_size * 2), 0
                    for row in rows:
                        f.write(",\n" + json.dumps(row, separators=(",", ":")))
                    rows_total += len(rows)
                    progress.update(len(rows))
                    if not next_key or next_key == resume_key:
                        break
                    resume_key = next_key
                    time.sleep(CDX_PAGE_DELAY)
                f.write("]\n")
            complete = True
            return True
        except requests.exceptions.RequestException as e:
            vb.write(content=f"\nCould not query cdx server after {rows_total:,} rows: {e}")
            return False
        except Exception as e:
            ex.exception(message="\nUnknown error while querying cdx server", e=e)
            return False
        finally:
            progress.close()
            session.close()
            if not complete:
                self.remove()  # never leave a partial cdx file that a later run would take as complete

    @staticmethod
    def _fetch_page(session: requests.Session, query: CDXquery, resume_key, page_size: int, remaining=None):
        """
        Fetch and parse one CDX page, retrying dropped connections, timeouts, truncated
        bodies, 429 and 5xx with exponential backoff. If the page was too slow for the
        gateway (504, cut off, read timeout), the retry asks for half the rows.

        Returns:
            tuple[list, str | None, int]: The snapshot rows, the resumption key (None on the
            last page) and the page size that succeeded.
        """
        for attempt in range(1, CDX_MAX_ATTEMPTS + 1):
            retry_after, too_slow = None, False
            size = page_size if remaining is None else min(page_size, remaining)
            try:
                r = session.get(query.page_url(size, resume_key), timeout=CDX_TIMEOUT)
                if r.status_code == 429 or r.status_code >= 500:
                    retry_after = parse_retry_after(r.headers.get("Retry-After"))
                    error = f"HTTP {r.status_code} {r.reason}"
                    too_slow = r.status_code == 504
                else:
                    r.raise_for_status()  # other 4xx will not get better by retrying
                    return (*CDXfile._parse_page(r.text), page_size)
            except (
                requests.exceptions.ReadTimeout,
                requests.exceptions.ChunkedEncodingError,
                ValueError,  # truncated json body
            ) as e:
                error = f"{type(e).__name__}: {e}"
                too_slow = True
            except (
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
            ) as e:
                error = f"{type(e).__name__}: {e}"
            if attempt == CDX_MAX_ATTEMPTS:
                break
            pause = min(CDX_MAX_BACKOFF, max(retry_after or 0, CDX_BACKOFF_BASE * 2 ** (attempt - 1)))
            shrink = ""
            if too_slow and page_size > CDX_MIN_PAGE_SIZE:
                page_size = max(CDX_MIN_PAGE_SIZE, page_size // 2)
                shrink = f" with {page_size} rows"
            vb.write(
                content=(
                    f"\nCDX page failed ({error}) - attempt {attempt}/{CDX_MAX_ATTEMPTS}, "
                    f"retrying in {int(pause)}s{shrink}"
                )
            )
            time.sleep(pause)
        raise requests.exceptions.RetryError(f"{error} (gave up after {CDX_MAX_ATTEMPTS} attempts)")

    @staticmethod
    def _parse_page(text: str):
        """
        Split a CDX json page into rows and resumption key.

        A page looks like `[[header], [row], ..., [], ["<resumeKey>"]]`; the trailing
        `[]` + key pair is missing on the last page and the whole page is `[]` if empty.
        """
        data = json.loads(text) if text.strip() else []
        rows = data[1:]  # drop header
        key = None
        if len(rows) >= 2 and rows[-2] == [] and len(rows[-1]) == 1:
            key = rows[-1][0]
            rows = rows[:-2]
        return [row for row in rows if len(row) == len(CDX_FIELDS)], key

    def count_rows(self) -> int:
        """
        Count the containing rows.
        """
        self._open(mode="r")
        count = sum(1 for _ in self._file_handler) - 1
        self._close()
        return count


class CSVfile(File):
    def __init__(self, filepath: str):
        super().__init__(filepath=filepath)

    def __iter__(self):
        self._open(mode="r")
        return csv.DictReader(self._file_handler)

    def write_rows(self, rows: list):
        """
        Write rows to the csv file.
        """
        self._open(mode="w")
        self._file_writer = csv.writer(self._file_handler)
        if isinstance(rows[0], str):
            self._file_writer.writerow(rows)
        else:
            self._file_writer.writerows(rows)

    def store_result(self):
        """
        Store all processed snapshots from the database to the CSV file.
        """
        db = Database()
        stmt = select(
            waybackup_snapshots.timestamp,
            waybackup_snapshots.url_archive,
            waybackup_snapshots.url_origin,
            waybackup_snapshots.redirect_url,
            waybackup_snapshots.redirect_timestamp,
            waybackup_snapshots.response,
            waybackup_snapshots.file,
        ).where(waybackup_snapshots.response.is_not(None))
        result = db.session.execute(statement=stmt)
        row_batchsize = 2500
        with self as f:
            f.write_rows(list(result.keys()))
            while True:
                rows = result.fetchmany(row_batchsize)
                if not rows:
                    break
                f.write_rows(rows)
        db.close()
