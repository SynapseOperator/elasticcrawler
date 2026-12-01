"""HTTP URL identity used by admission, parsing and redirect handling."""

import ipaddress
import re
from collections.abc import Collection
from urllib.parse import quote, urlsplit

import idna


def normalize_host(host: str) -> str:
    """Canonical ASCII DNS name or IP address, without brackets or a port."""
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if ":" in host:
        if "%" in host:
            raise ValueError("scoped IPv6 addresses are unsupported")
        return str(ipaddress.IPv6Address(host))
    name = idna.encode(host, uts46=True, std3_rules=True).decode("ascii")
    return name.removesuffix(".").lower()


def _path_without_dot_segments(path: str) -> str:
    # All paths here are absolute. Empty segments between slashes are significant.
    parts: list[str] = []
    for segment in path.split("/")[1:]:
        if segment == "..":
            if parts:
                parts.pop()
        elif segment != ".":
            parts.append(segment)
    if path.endswith(("/.", "/..")):
        parts.append("")
    return "/" + "/".join(parts)


def normalize_url(ref: str, base: str | None = None) -> str:
    """Resolve an HTTP(S) reference, retaining reserved escapes and query identity."""
    if re.search(r'[\x00-\x20\x7f\\<>"{}|^\x60]|%(?![0-9A-Fa-f]{2})', ref):
        raise ValueError("invalid URL character or percent escape")
    ref = ref.partition("#")[0]
    r = urlsplit(ref)
    has_query = "?" in ref
    scheme, authority, path, query = r.scheme, r.netloc, r.path, r.query
    if not scheme and base is not None:
        b = urlsplit(base)
        scheme = b.scheme
        if not ref.startswith("//"):
            authority = b.netloc
            if not path:
                path = b.path
                if not has_query:
                    query = b.query
                    has_query = "?" in base.partition("#")[0]
            elif not path.startswith("/"):
                path = b.path.rpartition("/")[0] + "/" + path
    if scheme not in {"http", "https"} or not authority or "@" in authority:
        raise ValueError("expected an HTTP(S) URL with a host and no user information")
    if authority.startswith("["):
        host, closing, suffix = authority[1:].partition("]")
        if not closing or ":" not in host or (suffix and not suffix.startswith(":")):
            raise ValueError("invalid IPv6 authority")
    else:
        host, colon, port_text = authority.partition(":")
        suffix = colon + port_text
    host = normalize_host(host)
    authority = f"[{host}]" if ":" in host else host
    if suffix:
        if not re.fullmatch(r":[0-9]{1,5}", suffix):
            raise ValueError("invalid port")
        port = int(suffix[1:])
        if not 1 <= port <= 65535:
            raise ValueError("invalid port")
        if port != (80 if scheme == "http" else 443):
            authority += f":{port}"
    path = _path_without_dot_segments(path or "/")
    safe = "/!$&'()*+,;=:@%-._~"
    path = quote(path, safe=safe)
    encoded_query = "?" + quote(query, safe=safe + "?[]") if has_query else ""
    # Hex digit case does not change the octet; an encoded slash remains encoded.
    resource = re.sub(r"%[0-9a-fA-F]{2}", lambda match: match[0].upper(), path + encoded_query)
    return f"{scheme}://{authority}{resource}"


def in_scope(url: str, allowed_hosts: Collection[str]) -> bool:
    """Check a canonical URL against the normalized host allowlist."""
    return urlsplit(url).hostname in allowed_hosts
