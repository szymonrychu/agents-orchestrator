"""Web UI links in chat text (S-181, S-187, S-248, S-252): the one URL pattern the chat link guard,
the owner-DM links-only rule and the service-message stripper share. Trailing sentence punctuation
and markdown emphasis are not part of a link; a link counts when its host is in `hosts`
(lower-case)."""

from __future__ import annotations

import re
from collections.abc import Iterator
from urllib.parse import unquote, urlsplit

from agents_orchestrator.settings import Settings

_URL = re.compile(r"https?://[^\s<>\"'()\[\]]+", re.IGNORECASE)
_TRAILING = ".,;:!?*_~`"
_SEPARATORS = (": ", " - ")
_PAGE_HEADS = ("specs", "tasks", "approvals")

LINKS_ONLY = "links_only"
LINKS_ONLY_TEXT = (
    "the owner DM takes only lab links: send only lab web-UI links to spec, task, approval or"
    " proposal pages (one per line, optional key prefix such as S-1, T-1, P-1, D-1 or approval)"
    " and at most one short neutral sentence; no counts, questions, summaries or reply"
    " instructions. Resend it in that form"
)
_KEY = re.compile(r"\b(?:[STPD]-\d+(?:\.\d+)*|approvals?)\b", re.IGNORECASE)
_WORD = re.compile(r"\w+(?:['-]\w+)*")
_SENTENCE_BREAK = re.compile(r"[.!;]\s+\S")
_NUMBERED = re.compile(r"^\s*\d+[.)]\s", re.MULTILINE)
_ASKING = re.compile(
    r"\?|\breply|\byes\b|\bapprov|\bdecisions?\b|\bquestions?\b|\bwaiting\b",
    re.IGNORECASE,
)
_MAX_RESIDUAL_WORDS = 12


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


def _residual(text: str, hosts: list[str]) -> list[str]:
    """The non-empty lines of `text` without its links on `hosts` and its key tokens; a line
    with no word left (a bullet, a separator) is empty."""
    for start, end in reversed(list(_spans(text, hosts))):
        text = text[:start] + " " + text[end:]
    lines = (_KEY.sub(" ", line).strip() for line in text.splitlines())
    return [line for line in lines if _WORD.search(line)]


def is_links_only(text: str, hosts: list[str]) -> bool:
    """True when `text` is fit for the owner DM (S-252): it links a page `has_page_link` accepts
    and, without its links and key tokens (S-n, T-n, P-n, D-n, approval), holds at most one
    sentence of at most `_MAX_RESIDUAL_WORDS` words with no question mark, no numbered list and no
    reply, yes, approve, decision, question or waiting wording."""
    if not has_page_link(text, hosts):
        return False
    lines = _residual(text, hosts)
    if not lines:
        return True
    if len(lines) > 1:
        return False
    rest = lines[0]
    return (
        len(_WORD.findall(rest)) <= _MAX_RESIDUAL_WORDS
        and not _SENTENCE_BREAK.search(rest)
        and not _NUMBERED.search(rest)
        and not _ASKING.search(rest)
    )


def owner_dm(
    settings: Settings, room: str | None, questions: str | None, bound_room: str | None = None
) -> bool:
    """True when a post to `room` lands in the owner DM (S-252): a `chat_link_owner_rooms` room.
    An omitted `room` is the sender's bound room (`bound_room`, None when unbound or unknown), so
    it counts when that room is an owner room or the session's `questions` is `links`."""
    if room is None:
        return questions == "links" or bound_room in settings.chat_link_owner_rooms
    return room in settings.chat_link_owner_rooms


def bound_room_matters(settings: Settings, room: str | None, questions: str | None) -> bool:
    """True when the bound room of the sender can change `owner_dm`: the room is omitted, the
    session is not `questions: links` and an owner room is configured (S-252)."""
    return room is None and questions != "links" and bool(settings.chat_link_owner_rooms)


def links_only_refused(settings: Settings, owner: bool, body: str | None) -> bool:
    """True when `body`, posted to the owner DM (`owner`), is not links only (S-252), whoever
    sends it: the `<chat-send>` guard, the occupier relay and the HTTP send apply it. Off without
    `chat_link_hosts`; an empty body passes."""
    if not (owner and body and settings.chat_link_hosts):
        return False
    return not is_links_only(body, settings.chat_link_hosts)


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
