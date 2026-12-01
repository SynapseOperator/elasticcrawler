"""One picklable HTML parsing operation shared by all execution modes."""

import hashlib
import os
import threading
import time
from dataclasses import dataclass
from email.message import Message

from lxml import etree, html

from .urls import normalize_url


@dataclass(frozen=True, slots=True)
class ParseInput:
    requested_url: str
    effective_url: str
    status: int
    content_type: str
    body: bytes


@dataclass(frozen=True, slots=True)
class ParsedPage:
    requested_url: str
    effective_url: str
    status: int
    content_type: str
    body_bytes: int
    body_sha256: str
    raw_hrefs: tuple[str, ...]
    links: tuple[str, ...]
    invalid_links: int
    parse_status: str
    error: str | None
    worker_pid: int
    worker_tid: int
    started_ns: int
    finished_ns: int
    parse_seconds: float
    cpu_seconds: float


def parse_page(page: ParseInput) -> ParsedPage:
    """Read actual entity bytes and resolve anchors against the effective document base."""
    started = time.perf_counter_ns()
    cpu_started = time.thread_time_ns()
    digest = hashlib.sha256(page.body).hexdigest()
    headers = Message()
    headers["Content-Type"] = page.content_type
    raw: list[str] = []
    links: dict[str, None] = {}
    invalid = 0
    error = None
    try:
        charset = headers.get_content_charset()
        if headers.get_content_type() == "application/xhtml+xml":
            parser = etree.XMLParser(encoding=charset, resolve_entities=False, no_network=True)
            document = etree.fromstring(page.body, parser=parser)
            namespace = "{http://www.w3.org/1999/xhtml}"
        else:
            document = html.document_fromstring(
                page.body, parser=html.HTMLParser(encoding=charset, no_network=True)
            )
            namespace = ""
        base = page.effective_url
        for element in document.iter(namespace + "base"):
            href = element.get("href")
            if href is not None:
                try:
                    base = normalize_url(href.strip(" \t\r\n\f"), base)
                except ValueError:
                    continue
                break
        for anchor in document.iter(namespace + "a"):
            href = anchor.get("href")
            if href is None:
                continue
            raw.append(href)
            try:
                link = normalize_url(href.strip(" \t\r\n\f"), base)
            except ValueError:
                invalid += 1
            else:
                links[link] = None
    except (etree.ParserError, etree.XMLSyntaxError, LookupError, ValueError) as exc:
        error = str(exc)
    finished = time.perf_counter_ns()
    return ParsedPage(
        requested_url=page.requested_url,
        effective_url=page.effective_url,
        status=page.status,
        content_type=page.content_type,
        body_bytes=len(page.body),
        body_sha256=digest,
        raw_hrefs=tuple(raw),
        links=tuple(links),
        invalid_links=invalid,
        parse_status="ok" if error is None else "error",
        error=error,
        worker_pid=os.getpid(),
        worker_tid=threading.get_native_id(),
        started_ns=started,
        finished_ns=finished,
        parse_seconds=(finished - started) / 1e9,
        cpu_seconds=(time.thread_time_ns() - cpu_started) / 1e9,
    )
