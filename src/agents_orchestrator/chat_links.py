"""Web UI links in chat text (S-181, S-187): the one URL pattern the chat link guard and the
service-message stripper share. Trailing sentence punctuation and markdown emphasis are not
part of a link; a link counts when its host is in `hosts` (lower-case)."""

from __future__ import annotations

import re
from collections.abc import Iterator
from urllib.parse import urlsplit

_URL = re.compile(r"https?://[^\s<>\"'()\[\]]+", re.IGNORECASE)
_TRAILING = ".,;:!?*_~`"
_SEPARATORS = (": ", " - ")


def _spans(text: str, hosts: list[str]) -> Iterator[tuple[int, int]]:
    for match in _URL.finditer(text):
        url = match.group(0).rstrip(_TRAILING)
        if (urlsplit(url).hostname or "") in hosts:
            yield match.start(), match.start() + len(url)


def has_link(text: str, hosts: list[str]) -> bool:
    """True when `text` links a page on one of `hosts`."""
    return any(_spans(text, hosts))


def strip_links(text: str, hosts: list[str]) -> str:
    """`text` without its links on `hosts`, for fixed-format service notices only.

    Only the ": " or " - " separator right before a link is removed; any other surroundings
    (punctuation after it, backticks, fences) are left as-is."""
    for start, end in reversed(list(_spans(text, hosts))):
        head = text[:start]
        for sep in _SEPARATORS:
            if head.endswith(sep):
                head = head.removesuffix(sep)
                break
        text = head + text[end:]
    return text
