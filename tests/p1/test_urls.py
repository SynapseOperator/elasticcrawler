import pytest

from elasticcrawler.urls import in_scope, normalize_host, normalize_url


@pytest.mark.parametrize(
    ("ref", "base", "expected"),
    [
        ("HTTP://EXAMPLE.COM:80", None, "http://example.com/"),
        ("https://Example.com:443/a/./b/../#f", None, "https://example.com/a/"),
        ("//Example.COM:8123/X", "http://test.sim/a", "http://example.com:8123/X"),
        ("x//y", "http://site.sim/A//b/c", "http://site.sim/A//b/x//y"),
        ("../../../x", "http://site.sim/A/b/", "http://site.sim/x"),
        ("../.", "http://site.sim/A/b/", "http://site.sim/A/"),
        ("/a/b/..", "http://site.sim", "http://site.sim/a/"),
        ("#frag", "http://site.sim/x?z=1&z=2", "http://site.sim/x?z=1&z=2"),
        ("?", "http://site.sim/X?q=1", "http://site.sim/X?"),
        ("?x=2&x=1&z=%2F", "http://site.sim/X?z=9", "http://site.sim/X?x=2&x=1&z=%2F"),
        ("http://例子.测试/页", None, "http://xn--fsqu00a.xn--0zwm56d/%E9%A1%B5"),
        ("http://faß.de/A", None, "http://xn--fa-hia.de/A"),
        ("http://[::1]:80/ok", None, "http://[::1]/ok"),
    ],
)
def test_normalize(ref, base, expected):
    assert normalize_url(ref, base) == expected
    assert normalize_url(expected) == expected


@pytest.mark.parametrize(
    "ref",
    [
        "javascript:alert(1)",
        "data:text/html,test",
        "mailto:name@example.test",
        "https:///p",
        "//",
        "http:relative",
        "http://user:test@example.test/",
        "http://.invalid/p",
        "http://host:65536/",
        "http://host:abc/",
        "http://host:/",
        "http://[::1]suffix/",
        "http://host/p%zz",
        "http://host/a b",
        "http://host/\npage",
        "http://allowed.sim\\@outside.sim/",
    ],
)
def test_reject_invalid_url(ref):
    with pytest.raises(ValueError):
        normalize_url(ref, "http://site.sim/seed")


def test_semantically_distinct_identities_and_exact_hosts():
    assert normalize_host("site。sim。") == "site.sim"
    with pytest.raises(ValueError):
        normalize_host("site.sim..")
    assert normalize_url("http://site.sim/a%2fb") == "http://site.sim/a%2Fb"
    urls = [
        normalize_url(path, "http://site.sim/")
        for path in ("/X", "/x", "/x/", "/x//", "/x%2Fy", "/x/y", "/x?x=2&x=1", "/x?x=1&x=2", "/x?")
    ]
    assert len(set(urls)) == len(urls)
    allowed = {normalize_host("例子.测试"), normalize_host("Site.SIM.")}
    assert in_scope(normalize_url("http://例子.测试/"), allowed)
    assert in_scope(normalize_url("http://SITE.SIM/a"), allowed)
    assert not in_scope(normalize_url("http://sub.site.sim/a"), allowed)
    assert not in_scope(normalize_url("http://site.sim.elsewhere.test/a"), allowed)
