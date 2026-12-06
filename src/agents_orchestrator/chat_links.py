"""Web UI links in chat text (S-181, S-187, S-248): the one URL pattern the chat link guard and
the service-message stripper share. Trailing sentence punctuation and markdown emphasis are not
part of a link; a link counts when its host is in `hosts` (lower-case)."""

from __future__ import annotations

import re
from collections.abc import Iterator
from urllib.parse import unquote, urlsplit

_URL = re.compile(r"https?://[^\s<>\"'()\[\]]+", re.IGNORECASE)
_TRAILING = ".,;:!?*_~`"
_SEPARATORS = (": ", " - ")
_PAGE_HEADS = ("specs", "tasks", "approvals")


def _spans(text: str, hosts: list[str]) -> Iterator[tuple[int, int]]:
    for match in _URL.finditer(text):
        url = match.group(0).rstrip(_TRAILING)
        if (urlsplit(url).hostname or "") in hosts:
            yield match.start(), match.start() + len(url)


def has_link(text: str, hosts: list[str]) -> bool:
    """True when `text` links a page on one of `hosts`."""
    return any(_spans(text, hosts))


def has_page_link(text: str, hosts: list[str]) -> bool:
    """True when `text` links, on one of `hosts`, a spec, task, approval or proposal page: the
    first path segment is `specs`, `tasks` or `approvals`, or the path starts `settings/proposals`
    (S-248)."""
    for start, end in _spans(text, hosts):
        path = urlsplit(text[start:end]).path
        head, ref = ([unquote(p) for p in path.split("/") if p] + ["", ""])[:2]
        if head in _PAGE_HEADS or (head, ref) == ("settings", "proposals"):
            return True
    return False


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
