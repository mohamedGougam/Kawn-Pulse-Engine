from __future__ import annotations

import random
from dataclasses import dataclass

from app.services.ai_service import AIService
from app.services.category_service import CATEGORY_OTHER, category_for_source
from app.services.outlet_registry import news_outlet_names
from app.services.normalization_service import NormalizedItem
from app.utils.text_utils import (
    best_sentence,
    clean_text,
    is_low_quality,
    trim_text,
)


@dataclass
class CardDraft:
    source_index: int  # index back into items list, used by aggregation_service
    quote: str
    theme: str | None
    sentiment: str
    display_label: str


# Every curated outlet (global and regional, from app/services/outlet_registry)
# is fetched through the shared News connector, so they must all share its
# capping family here - otherwise each regional outlet would wrongly get its
# own max_source_items_per_connector allotment instead of competing for the
# same "News" pool, which is inconsistent with how they are fetched.
_NEWS_OUTLET_NAMES = news_outlet_names()


def connector_family_for_source(source: str) -> str:
    """Collapses a real outlet display name (BBC, CNN, Al Jazeera, ...) back
    to the shared "News" connector identity for grouping/capping purposes
    only (per-source item caps, round-robin card selection). Substack and
    Medium share the dedicated "Newsletter" connector family."""
    low = source.lower()
    if low in {"substack", "medium"}:
        return "Newsletter"
    return "News" if low in _NEWS_OUTLET_NAMES else source


def display_label_for_source(source: str) -> str:
    src_lower = source.lower()
    if src_lower == "substack":
        return "Substack newsletter"
    if src_lower == "medium":
        return "Medium article"
    if src_lower == "devto":
        return "DEV article"
    if src_lower == "hashnode":
        return "Hashnode article"
    if src_lower in _NEWS_OUTLET_NAMES:
        return "News quote" if src_lower == "news" else f"{source} quote"
    elif src_lower == "youtube":
        return "YouTube clip"
    elif src_lower == "reddit":
        return "Reddit reaction"
    elif src_lower == "bluesky":
        return "Bluesky post"
    elif src_lower == "hackernews":
        return "HN discussion"
    elif src_lower == "mastodon":
        return "Mastodon post"
    elif src_lower == "lemmy":
        return "Lemmy discussion"
    elif src_lower == "peertube":
        return "PeerTube video"
    elif src_lower == "lobsters":
        return "Lobsters thread"
    elif src_lower == "discourse":
        return "Forum discussion"
    elif src_lower == "producthunt":
        return "Product Hunt"
    else:
        return f"{source} reaction"


def _interleave_bucket_by_outlet(bucket: list[tuple[int, NormalizedItem]], rnd: random.Random) -> list[tuple[int, NormalizedItem]]:
    """Spread items across distinct outlets inside a multi-outlet family (e.g. News)."""
    by_outlet: dict[str, list[tuple[int, NormalizedItem]]] = {}
    for entry in bucket:
        by_outlet.setdefault(entry[1].source, []).append(entry)
    if len(by_outlet) <= 1:
        rnd.shuffle(bucket)
        return bucket
    for entries in by_outlet.values():
        rnd.shuffle(entries)
    outlets = list(by_outlet.keys())
    rnd.shuffle(outlets)
    ordered: list[tuple[int, NormalizedItem]] = []
    idx = 0
    while any(idx < len(by_outlet[o]) for o in outlets):
        for o in outlets:
            if idx < len(by_outlet[o]):
                ordered.append(by_outlet[o][idx])
        idx += 1
    return ordered


class PulseCardService:
    def __init__(self, ai: AIService) -> None:
        self.ai = ai

    def build_cards(self, topic: str, items: list[NormalizedItem], *, max_cards: int) -> list[CardDraft]:
        if not items:
            return []

        # Deterministic per-topic randomness so UI is stable across re-renders.
        rnd = random.Random(abs(hash(topic)) % (2**32))

        # Group items by connector family (real outlet names all collapse
        # back to "News" here), interleaving outlets inside multi-outlet buckets.
        by_source: dict[str, list[tuple[int, NormalizedItem]]] = {}
        for idx, it in enumerate(items):
            by_source.setdefault(connector_family_for_source(it.source), []).append((idx, it))
        for src in list(by_source):
            by_source[src] = _interleave_bucket_by_outlet(by_source[src], rnd)

        # Keep "other" sources (e.g. Wikipedia editor talk pages) capped so they
        # don't crowd out social media and newsletter cards; overflow can fill later
        # only if primary sources fall short.
        primary_sources = [s for s in by_source if category_for_source(s) != CATEGORY_OTHER]
        other_sources = [s for s in by_source if category_for_source(s) == CATEGORY_OTHER]
        primary_sources.sort(key=lambda s: -len(by_source[s]))
        other_sources.sort(key=lambda s: -len(by_source[s]))

        picked: list[tuple[int, NormalizedItem]] = []
        overpick = max_cards * 3

        def _round_robin(sources: list[str], target_len: int, *, per_source_limit: int | None = None) -> None:
            if not sources:
                return
            cursors = {s: 0 for s in sources}
            while len(picked) < target_len:
                progressed = False
                for src in sources:
                    cap = len(by_source[src]) if per_source_limit is None else min(len(by_source[src]), per_source_limit)
                    if cursors[src] < cap:
                        picked.append(by_source[src][cursors[src]])
                        cursors[src] += 1
                        progressed = True
                        if len(picked) >= target_len:
                            break
                if not progressed:
                    break

        if primary_sources:
            _round_robin(primary_sources, overpick)
            # Allow a small number of "other" (e.g. Wikipedia) cards up front,
            # and keep the rest as fallback only if primary sources had fewer items.
            _round_robin(other_sources, overpick, per_source_limit=max(2, max_cards // 10))
            if len(picked) < max_cards:
                already = {idx for idx, _ in picked}
                for src in other_sources:
                    for pair in by_source[src]:
                        if pair[0] not in already:
                            picked.append(pair)
                            already.add(pair[0])
                            if len(picked) >= overpick:
                                break
        else:
            _round_robin(other_sources, overpick)

        if not picked:
            return []

        texts_for_ai = [(it.text or it.title or "") for _, it in picked]
        sentiments = self.ai.sentiment.analyze([trim_text(t, max_len=240) for t in texts_for_ai])

        themes = self.ai.extract_themes(topic) or []

        drafts: list[CardDraft] = []
        for i, (orig_idx, it) in enumerate(picked):
            raw = it.text or it.title or ""
            cleaned = clean_text(raw)
            quote = best_sentence(cleaned, max_len=220) if cleaned else ""

            if not quote or is_low_quality(quote, min_len=12, min_words=2):
                title_clean = clean_text(it.title or "")
                if title_clean and not is_low_quality(title_clean, min_len=12, min_words=2):
                    quote = title_clean
                else:
                    continue

            quote = trim_text(quote, max_len=220)

            s = sentiments[i] if i < len(sentiments) else None
            sentiment = (s.label if s else "neutral")

            theme = None
            if themes:
                theme = themes[i % len(themes)]

            display_label = display_label_for_source(it.source)

            drafts.append(
                CardDraft(
                    source_index=orig_idx,
                    quote=quote,
                    theme=theme,
                    sentiment=sentiment,
                    display_label=display_label,
                )
            )

            if len(drafts) >= max_cards:
                break

        return drafts
