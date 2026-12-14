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

# The CDX index is fetched with the CDX server's pagination API: the query is split into
# numbered pages of fixed index blocks (pageSize=1 is the smallest), so every request costs the
# server a small, bounded amount of work no matter how sparse the matching snapshots are.
CDX_PAGE_SIZE = 1
# The CDX server is throttled much harder than snapshot downloads, so it has its own, slower
# pacing - independent of --delay/--wait, which keep applying to the downloads only.
# Pause between two page requests adapts to the server: it doubles whenever the server pushes
# back (a 429, or CDX_PUSHBACK_AFTER_FAILS failed attempts in a row on one page; up to
# CDX_PAGE_DELAY_MAX) and steps down by CDX_PAGE_DELAY_STEP after CDX_PAGE_DELAY_RELAX_AFTER
# pages in a row without push-back (down to CDX_PAGE_DELAY_MIN).
CDX_PAGE_DELAY_START = 20
CDX_PAGE_DELAY_MIN = 10
CDX_PAGE_DELAY_MAX = 60
CDX_PAGE_DELAY_STEP = 5
CDX_PAGE_DELAY_RELAX_AFTER = 10
# A single 5xx or dropped connection is load shedding and only retried; this many failed
# attempts in a row on the same page count as push-back.
CDX_PUSHBACK_AFTER_FAILS = 3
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

    @property
    def num_pages_url(self) -> str:
        """
        str: Url asking the CDX server how many pages the query spans. Without `output=json`
        and `fl`: in json mode the server answers with an empty table instead of the number.
        """
        url = self.query_url.replace("output=json&", "").replace(f"&fl={','.join(CDX_FIELDS)}", "")
        return f"{url}&showNumPages=true&pageSize={CDX_PAGE_SIZE}"

    def page_url(self, page: int) -> str:
        """
        str: Url of the numbered `page` (0-based) of the query.
        """
        return f"{self.query_url}&page={page}&pageSize={CDX_PAGE_SIZE}"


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


class CDXError(Exception):
    """
    The CDX server gave an answer that will not change on retry.
    """


class _CDXPacer:
    """
    Adaptive pause between CDX page requests: doubles on push-back, steps down slowly after a
    run of pages without it. Push-back is a 429 (the server says this client is too fast) or a
    page failing CDX_PUSHBACK_AFTER_FAILS times in a row. An occasional 5xx is general load
    shedding - a longer pause does not make it rarer - so it is only retried with backoff.
    """

    def __init__(self, delay: float):
        self.delay = min(CDX_PAGE_DELAY_MAX, max(CDX_PAGE_DELAY_MIN, delay))
        self._clean = 0

    def pushback(self, reason: str):
        self._clean = 0
        new = min(CDX_PAGE_DELAY_MAX, self.delay * 2)
        if new != self.delay:
            self.delay = new
            vb.write(content=f"\n{reason} - pause between pages raised to {int(self.delay)}s")

    def page_done(self):
        self._clean += 1
        if self._clean >= CDX_PAGE_DELAY_RELAX_AFTER and self.delay > CDX_PAGE_DELAY_MIN:
            self.delay = max(CDX_PAGE_DELAY_MIN, self.delay - CDX_PAGE_DELAY_STEP)
            self._clean = 0
            vb.write(verbose=True, content=f"\nCDX pause between pages lowered to {int(self.delay)}s")


class CDXfile(File):
    """
    The cdx file holds the raw CDX query result in the json-lines layout of the CDX server:

        [["timestamp","digest","mimetype","statuscode","original"],
        ["2024...","...","text/html","200","https://example.com/"],
        ...
        ["2024...","...","text/html","200","https://example.com/last"]]

    It is fetched page by page. While the query runs, a `<cdx>.resume` sidecar records the next
    page and the file size after the last complete page, so an interrupted or abandoned query
    continues where it stopped on the next run. A cdx file without a sidecar is complete.
    """

    def __init__(self, filepath: str):
        super().__init__(filepath=filepath)
        self._cdxquery = None
        self.resumefile = f"{filepath}.resume"

    def __iter__(self):
        self._open(mode="r")
        return iter(self._file_handler)

    def remove(self):
        super().remove()
        if os.path.exists(self.resumefile):
            os.remove(self.resumefile)

    def _read_resume(self) -> Optional[dict]:
        try:
            with open(self.resumefile, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def _write_resume(self, state: dict):
        tmp = f"{self.resumefile}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f)
        os.replace(tmp, self.resumefile)

    def request_snapshots(self, query: CDXquery) -> bool:
        """
        Fetch the CDX index for `query` into the cdx file, one numbered page at a time.

        Pages are spaced by an adaptive pause (see _CDXPacer); a failed page is retried with exponential
        backoff from CDX_BACKOFF_BASE, honouring Retry-After. If a page keeps failing (or the
        run is interrupted), the pages fetched so far are kept and the next run resumes.

        Returns:
            bool: True if the cdx file is complete, False otherwise.
        """
        state = self._read_resume()
        if not self._new and state is None and os.path.getsize(self.filepath) > 0:
            return True  # complete cdx file from an earlier run (an empty file is a run stopped before page 0)
        if state is not None and (state.get("query") != query.query_url or not os.path.exists(self.filepath)):
            vb.write(content="\nCDX query changed since the interrupted run - starting the CDX download over")
            state = None

        session = requests.Session()
        session.headers.update(
            {"User-Agent": f"bitdruid-python-wayback-downloader/{version('pywaybackup')}", "Accept": "application/json"}
        )
        progress = None
        try:
            if state is None:
                pages = self._fetch(session, query.num_pages_url, self._parse_num_pages)
                with open(self.filepath, "w", encoding="utf-8") as f:
                    f.write("[" + json.dumps(CDX_FIELDS, separators=(",", ":")))
                    offset = f.tell()
                state = {
                    "query": query.query_url,
                    "pages": pages,
                    "next": 0,
                    "rows": 0,
                    "offset": offset,
                }
                self._write_resume(state)
                vb.write(content=f"\nCDX query spans {pages:,} pages")
            else:
                vb.write(
                    content=(
                        f"\nResuming interrupted CDX download at page {state['next']:,} of {state['pages']:,} "
                        f"({state['rows']:,} rows so far)"
                    )
                )

            max_rows = query.max_rows
            pacer = _CDXPacer(CDX_PAGE_DELAY_START)
            progress = Progressbar(
                unit="page", desc="download cdx".ljust(15), total=state["pages"], initial=state["next"]
            )
            with open(self.filepath, "r+", encoding="utf-8") as f:
                f.seek(state["offset"])
                f.truncate()  # drop a page that was written but not recorded
                while state["next"] < state["pages"] and (max_rows is None or state["rows"] < max_rows):
                    rows = self._fetch(session, query.page_url(state["next"]), self._parse_page, pacer.pushback)
                    if max_rows is not None:
                        rows = rows[: max_rows - state["rows"]]
                    for row in rows:
                        f.write(",\n" + json.dumps(row, separators=(",", ":")))
                    f.flush()
                    os.fsync(f.fileno())
                    pacer.page_done()
                    state.update(next=state["next"] + 1, rows=state["rows"] + len(rows), offset=f.tell())
                    self._write_resume(state)
                    progress.update(1)
                    if state["next"] < state["pages"]:
                        time.sleep(pacer.delay)
                f.write("]\n")
            os.remove(self.resumefile)
            vb.write(content=f"\nCDX download complete: {state['rows']:,} rows")
            return True

        except (requests.exceptions.RequestException, CDXError) as e:
            done = f" at page {state['next']:,} of {state['pages']:,}" if state else ""
            vb.write(
                content=(
                    f"\nCDX download stopped{done}: {e}"
                    f"\nProgress is kept - run the same command again later to resume the CDX download."
                )
            )
            return False
        except KeyboardInterrupt:
            vb.write(content="\nCDX download interrupted - run the same command again to resume.")
            raise
        except Exception as e:
            ex.exception(message="\nUnknown error while querying cdx server", e=e)
            return False
        finally:
            if progress:
                progress.close()
            session.close()

    @staticmethod
    def _fetch(session: requests.Session, url: str, parse, on_pushback=None):
        """
        GET `url` and return `parse(body)`, retrying dropped connections, timeouts, truncated
        bodies, 429 and 5xx with exponential backoff. Other 4xx are raised at once.
        """
        for attempt in range(1, CDX_MAX_ATTEMPTS + 1):
            retry_after = None
            try:
                r = session.get(url, timeout=CDX_TIMEOUT)
                if r.status_code == 429 or r.status_code >= 500:
                    retry_after = parse_retry_after(r.headers.get("Retry-After"))
                    error = f"HTTP {r.status_code} {r.reason}"
                    if on_pushback and r.status_code == 429:
                        on_pushback("CDX server says we are too fast")
                else:
                    r.raise_for_status()
                    return parse(r.text)
            except (
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                requests.exceptions.ChunkedEncodingError,
                ValueError,  # truncated or garbled body
            ) as e:
                error = f"{type(e).__name__}: {e}"
            if on_pushback and attempt == CDX_PUSHBACK_AFTER_FAILS:
                on_pushback(f"CDX page failed {attempt} times in a row")
            if attempt == CDX_MAX_ATTEMPTS:
                break
            pause = min(CDX_MAX_BACKOFF, max(retry_after or 0, CDX_BACKOFF_BASE * 2 ** (attempt - 1)))
            vb.write(
                content=(
                    f"\nCDX request failed ({error}) - attempt {attempt}/{CDX_MAX_ATTEMPTS}, retrying in {int(pause)}s"
                )
            )
            time.sleep(pause)
        raise requests.exceptions.RetryError(f"{error} (gave up after {CDX_MAX_ATTEMPTS} attempts)")

    @staticmethod
    def _parse_num_pages(text: str) -> int:
        """
        Parse the page count. A 200 answer that is not a number will not change on retry,
        so it is raised as a non-retryable error.
        """
        try:
            return int(text.strip())
        except ValueError:
            raise CDXError(f"unexpected answer to the CDX page count request: {text.strip()[:200]!r}") from None

    @staticmethod
    def _parse_page(text: str) -> list:
        """
        Parse one CDX json page (`[[header], [row], ...]`, or `[]` if empty) into its rows.
        """
        data = json.loads(text) if text.strip() else []
        return [row for row in data[1:] if len(row) == len(CDX_FIELDS)]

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
