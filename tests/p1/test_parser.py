import hashlib
import multiprocessing
import os
import threading
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

import pytest

from elasticcrawler.parser import ParseInput, parse_page


def page(body: bytes, content_type: str = "text/html; charset=utf-8") -> ParseInput:
    return ParseInput("http://one.sim/start", "http://two.sim/dir/index", 200, content_type, body)


def test_effective_url_recovery_and_invalid_schemes():
    inp = page(
        b'<html><a href="../X#hi">x<a href="//three.sim/A">y<a href="../X">z'
        b'<a href="mailto:a@b"><a href="javascript:void(0)"><a href="data:abc"><a>empty'
    )
    result = parse_page(inp)
    assert result.parse_status == "ok"
    assert result.requested_url == inp.requested_url
    assert result.effective_url == inp.effective_url
    assert result.links == ("http://two.sim/X", "http://three.sim/A")
    assert result.raw_hrefs[:3] == ("../X#hi", "//three.sim/A", "../X")
    assert result.invalid_links == 3
    assert result.body_bytes == len(inp.body)
    assert result.body_sha256 == hashlib.sha256(inp.body).hexdigest()


def test_first_valid_base_and_http_charset():
    inp = page(
        '<base href="ftp://bad/"><base href="../base/"><base href="/wrong/">'
        '<a href="caf\xe9">'.encode("iso-8859-1"),
        "text/html; charset=iso-8859-1",
    )
    assert parse_page(inp).links == ("http://two.sim/base/caf%C3%A9",)


def test_empty_document_parse_failure():
    result = parse_page(page(b""))
    assert result.parse_status == "error" and result.error
    assert result.body_bytes == 0


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_parser_executes_in_real_worker_and_pool_shuts_down(mode):
    inp = page(b'<a href="?a=1&amp;a=2">hello</a>')
    expected = parse_page(inp)
    if mode == "thread":
        pool = ThreadPoolExecutor(max_workers=2)
    else:
        pool = ProcessPoolExecutor(max_workers=2, mp_context=multiprocessing.get_context("spawn"))
    with pool:
        results = list(pool.map(parse_page, [inp] * 3))
    for result in results:
        assert result.body_sha256 == expected.body_sha256
        assert result.body_bytes == expected.body_bytes
        assert result.links == expected.links == ("http://two.sim/dir/index?a=1&a=2",)
        assert result.parse_status == "ok" and result.finished_ns >= result.started_ns
        if mode == "thread":
            assert result.worker_pid == os.getpid()
            assert result.worker_tid != threading.get_native_id()
        else:
            assert result.worker_pid != os.getpid()
    with pytest.raises(RuntimeError):
        pool.submit(parse_page, inp)


def test_xhtml_namespace_and_base():
    body = (
        b'<x:html xmlns:x="http://www.w3.org/1999/xhtml">'
        b'<x:head><x:base href="/docs/"/></x:head>'
        b'<x:body><x:a href="next">Next</x:a></x:body></x:html>'
    )
    assert parse_page(page(body, "application/xhtml+xml")).links == ("http://two.sim/docs/next",)
    assert parse_page(page(body[:-5], "application/xhtml+xml")).parse_status == "error"
