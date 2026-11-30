"""Generate a page and its distinct outgoing edges without storing the graph."""

import hashlib
import random
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path


@dataclass(frozen=True)
class Config:
    seed: int
    sites: int
    pages: int
    min_links: int
    max_links: int
    internal_ratio: float
    delay_ms: int = 0
    faults: bool = False
    timeout_ms: int = 1000

    def __post_init__(self) -> None:
        for key in ("seed", "sites", "pages", "min_links", "max_links", "delay_ms", "timeout_ms"):
            if type(getattr(self, key)) is not int:
                raise ValueError(f"{key} must be an integer")
        if self.seed < 0 or not 1 <= self.sites <= self.pages:
            raise ValueError("expected seed >= 0 and 1 <= sites <= pages")
        if not 1 <= self.min_links <= self.max_links < self.pages:
            raise ValueError("expected 1 <= min_links <= max_links < pages")
        if type(self.internal_ratio) not in (int, float) or not 0 <= self.internal_ratio <= 1:
            raise ValueError("internal_ratio must be a number between 0 and 1")
        if type(self.faults) is not bool or self.delay_ms < 0 or self.timeout_ms < 1:
            raise ValueError("expected boolean faults, delay_ms >= 0 and timeout_ms >= 1")

    @classmethod
    def from_file(cls, path: str | Path) -> "Config":
        with Path(path).open("rb") as stream:
            values = tomllib.load(stream)
        unknown = values.keys() - {field.name for field in fields(cls)}
        if unknown:
            raise ValueError("unknown configuration fields: " + ", ".join(sorted(unknown)))
        return cls(**values)


def _sample(rng: random.Random, size: int, count: int, excluded: list[int]) -> list[int]:
    """Sample compact ranks, then expand the gaps at the excluded positions."""
    ranks = rng.sample(range(size - len(excluded)), count)
    for gap in sorted(excluded):
        ranks = [rank + (rank >= gap) for rank in ranks]
    return ranks


class Graph:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.hosts = tuple(f"site-{n:03}.sim" for n in range(1, config.sites + 1))
        self.starts = tuple(
            (n * config.pages + config.sites - 1) // config.sites for n in range(config.sites + 1)
        )

    def site(self, page_id: int) -> int:
        return page_id * self.config.sites // self.config.pages

    def host(self, page_id: int) -> str:
        return self.hosts[self.site(page_id)]

    def url(self, page_id: int) -> str:
        return f"http://{self.host(page_id)}/p/{page_id}"

    def links(self, page_id: int) -> tuple[int, ...]:
        cfg = self.config
        rng = random.Random((cfg.seed << 64) + page_id)
        degree = rng.randint(cfg.min_links, cfg.max_links)
        site = self.site(page_id)
        start, end = self.starts[site], self.starts[site + 1]
        width = end - start
        # This first edge forms a cycle spanning every page, including site boundaries.
        successor = (page_id + 1) % cfg.pages
        local = [page_id - start]
        remote = []
        if start <= successor < end:
            local.append(successor - start)
        else:
            remote.append(successor if successor < start else successor - width)

        # Account for the mandatory edge, local capacity and remote capacity.
        desired = round(degree * cfg.internal_ratio) - (len(local) - 1)
        local_count = min(degree - 1, width - len(local), max(0, desired))
        local_count = max(local_count, degree - 1 - (cfg.pages - width - len(remote)))
        local_ranks = _sample(rng, width, local_count, local)
        remote_ranks = _sample(rng, cfg.pages - width, degree - 1 - local_count, remote)
        return (
            successor,
            *(n + start for n in local_ranks),
            *(n if n < start else n + width for n in remote_ranks),
        )

    def render(self, page_id: int, links: tuple[int, ...] | None = None) -> bytes:
        if links is None:
            links = self.links(page_id)
        site = self.site(page_id)
        observations = hashlib.blake2s(f"{self.config.seed}/{page_id}".encode()).digest()
        words = ("crest", "ridge", "field", "delta", "shore", "basin", "peak", "slope")
        terrain = " ".join(words[n % len(words)] for n in observations[: 4 + observations[0] % 24])
        anchors = []
        for target in links:
            href = f"/p/{target}" if self.site(target) == site else self.url(target)
            anchors.append(f'<li><a href="{href}">Page {target}</a></li>')
        return (
            '<!doctype html>\n<html lang="en"><head><meta charset="utf-8">'
            f"<title>Page {page_id} · {self.hosts[site]}</title></head><body>"
            f"<h1>Page {page_id}</h1><p>{terrain}.</p><ul>"
            + "".join(anchors)
            + "</ul></body></html>\n"
        ).encode("utf-8")
