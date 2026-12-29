from __future__ import annotations

import html as _html
import re
from hashlib import sha256


_WS_RE = re.compile(r"\s+")
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
_MD_LINK_RE = re.compile(r"\[([^\]]+)\]\((?:https?://|www\.)[^)]+\)", re.IGNORECASE)
_MD_CODE_BLOCK_RE = re.compile(r"```[\s\S]*?```|`([^`]+)`")
_MD_HEADING_RE = re.compile(r"(?:^|\n)\s{0,3}#{1,6}\s+")
_MD_BLOCKQUOTE_RE = re.compile(r"(?:^|\n)\s*>\s?")
_MD_EMPH_RE = re.compile(r"(\*\*|__|\*|~~)")
_MD_BULLET_RE = re.compile(r"(?:^|\n)\s*[-*•]\s+")
_ISO_TS_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?\b"
)
_DATE_PREFIX_RE = re.compile(
    r"^(?:published|updated|posted)\s*(?:on|at|:)?\s*[A-Za-z0-9,:/\-\s]{4,32}[-–—|:]\s*",
    re.IGNORECASE,
)
_HASHTAG_RE = re.compile(r"#\w+")
_MENTION_RE = re.compile(r"(?:^|\s)@\w+")
_EMOJI_RE = re.compile(
    "[\U0001F300-\U0001FAFF\U00002600-\U000027BF\U0001F000-\U0001F02F\U0001F100-\U0001F1FF]+",
    flags=re.UNICODE,
)
_BRACKET_NOTE_RE = re.compile(r"\[[^\]]{1,40}\]")  # like [music], [applause]
_MULTI_PUNCT_RE = re.compile(r"([!?.,])\1{2,}")
_NON_PRINTABLE_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]")


def strip_html(text: str) -> str:
    if not text:
        return ""
    no_tags = _HTML_TAG_RE.sub(" ", text)
    decoded = _html.unescape(no_tags)
    return decoded


def normalize_ws(text: str) -> str:
    return _WS_RE.sub(" ", (text or "").strip())


def clean_text(text: str) -> str:
    """Aggressive cleanup for UI-quote-quality content."""
    if not text:
        return ""
    t = strip_html(text)
    t = _ZERO_WIDTH_RE.sub("", t)
    t = _NON_PRINTABLE_RE.sub(" ", t)
    t = _MD_LINK_RE.sub(r"\1", t)
    t = _MD_CODE_BLOCK_RE.sub(lambda m: m.group(1) or " ", t)
    t = _MD_HEADING_RE.sub(" ", t)
    t = _MD_BLOCKQUOTE_RE.sub(" ", t)
    t = _MD_BULLET_RE.sub(" ", t)
    t = _MD_EMPH_RE.sub("", t)
    t = _ISO_TS_RE.sub(" ", t)
    t = _DATE_PREFIX_RE.sub("", t)
    t = _URL_RE.sub(" ", t)
    t = _HASHTAG_RE.sub(" ", t)
    t = _MENTION_RE.sub(" ", t)
    t = _BRACKET_NOTE_RE.sub(" ", t)
    t = _EMOJI_RE.sub(" ", t)
    t = _MULTI_PUNCT_RE.sub(r"\1", t)
    t = normalize_ws(t)
    return t


def _ratio_alpha(text: str) -> float:
    if not text:
        return 0.0
    letters = sum(1 for c in text if c.isalpha())
    return letters / max(1, len(text))


def is_low_quality(text: str, *, min_len: int = 16, min_words: int = 3) -> bool:
    """Reject very short, hashtag-spam, link-heavy, or near-empty content."""
    t = normalize_ws(text)
    if len(t) < min_len:
        return True

    words = t.split()
    if len(words) < min_words:
        return True

    if _ratio_alpha(t) < 0.45:
        return True

    if len(set(t.lower())) < 6:
        return True

    return False


def is_spam_like(text: str, *, min_len: int = 12) -> bool:
    t = normalize_ws(text)
    if len(t) < min_len:
        return True
    if len(set(t.lower())) < 6:
        return True
    return False


def best_sentence(text: str, *, max_len: int = 240, min_len: int = 30) -> str:
    """Pick the most quote-worthy sentence from a longer paragraph."""
    t = normalize_ws(text)
    if not t:
        return ""

    parts = re.split(r"(?<=[.!?])\s+", t)
    candidates = [p.strip() for p in parts if p.strip()]
    good = [p for p in candidates if len(p) >= min_len and not is_low_quality(p, min_len=min_len, min_words=4)]

    if good:
        good.sort(key=lambda s: (abs(len(s) - 140), -len(s)))
        return trim_text(good[0], max_len=max_len)

    return trim_text(t, max_len=max_len)


def trim_text(text: str, *, max_len: int = 600) -> str:
    t = normalize_ws(text)
    if len(t) <= max_len:
        return t
    return t[: max_len - 1].rstrip() + "…"


def content_fingerprint(*parts: str) -> str:
    joined = "||".join(normalize_ws(p) for p in parts if p is not None)
    return sha256(joined.encode("utf-8")).hexdigest()


_WORD_RE = re.compile(r"\w+", re.UNICODE)
# Words too generic to require a match on their own (kept lowercase).
_STOPWORDS_FOR_MATCH = {
    "the", "a", "an", "of", "for", "and", "or", "to", "in", "on", "with",
    "is", "are", "be", "as", "at", "by", "it", "this", "that",
}


def _significant_tokens(topic: str) -> list[str]:
    tokens = [t.lower() for t in _WORD_RE.findall(topic or "")]
    significant = [t for t in tokens if len(t) >= 3 and t not in _STOPWORDS_FOR_MATCH]
    # If everything got filtered out (e.g. topic is itself short/all-stopword),
    # fall back to whatever tokens exist so short topics can still match.
    return significant or tokens


def significant_tokens(topic: str) -> list[str]:
    """Public name for the tokenizer topic_matches() uses, so connectors that
    need to turn a topic into search terms (e.g. Mastodon hashtags) split it
    exactly the way relevance matching does."""
    return _significant_tokens(topic)


def topic_matches(topic: str, text: str, *, min_token_ratio: float = 0.5) -> bool:
    """Loose relevance check used to filter streamed posts / RSS entries
    that weren't fetched by a per-topic query in the first place (Bluesky
    firehose, Reddit stream, and the fixed-URL major-outlet RSS feeds all
    pull broad content and need to be matched against a topic client-side).

    Matches if either:
      - the whole topic phrase appears verbatim (normalized) in the text, or
      - at least `min_token_ratio` of the topic's significant words appear
        as whole words in the text.

    Deliberately lenient (word-presence, not phrase order/proximity) since
    over-strict matching silently starves a topic of results just as much
    as a connector outage does.
    """
    if not topic or not text:
        return False

    topic_norm = normalize_ws(topic).lower()
    text_norm = normalize_ws(text).lower()

    if not topic_norm or not text_norm:
        return False

    if topic_norm in text_norm:
        return True

    topic_tokens = _significant_tokens(topic_norm)
    if not topic_tokens:
        return False

    text_tokens = set(_WORD_RE.findall(text_norm))
    hits = sum(1 for t in topic_tokens if t in text_tokens)

    if len(topic_tokens) == 1:
        return hits == 1

    return (hits / len(topic_tokens)) >= min_token_ratio


def trim_words(text: str, *, max_len: int) -> str:
    """Like trim_text, but never cuts through the middle of a word."""
    t = normalize_ws(text)
    if len(t) <= max_len:
        return t
    cut = t[:max_len]
    if " " in cut:
        cut = cut.rsplit(" ", 1)[0]
    return cut.rstrip(" ,;:-") + "…"


def headline_and_brief(title: str | None, text: str | None) -> tuple[str, str]:
    """The one rule for what a card shows. Deterministic, no AI.

    Headline: the source title, else the first sentence of the text.
    Brief: the source text, without repeating the headline. May be empty
    (some sources only give a title).
    """
    head = clean_text(title or "")
    body = clean_text(text or "")
    if not head:
        first, _, rest = body.partition(". ")
        if rest and len(first) <= 110:
            return first, trim_words(rest, max_len=600)
        head = trim_words(body, max_len=90)
        return head, "" if head == body else trim_words(body, max_len=600)
    if body.lower().startswith(head.lower()):
        body = body[len(head):].lstrip(" .:-–—|")
    return trim_words(head, max_len=140), trim_words(body, max_len=600)
