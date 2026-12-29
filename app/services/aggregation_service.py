from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.connectors.bluesky_firehose_connector import BlueskyFirehoseConnector
from app.connectors.devto_connector import DevToConnector
from app.connectors.discourse_connector import DiscourseConnector
from app.connectors.hackernews_connector import HackerNewsConnector
from app.connectors.hashnode_connector import HashnodeConnector
from app.connectors.lemmy_connector import LemmyConnector
from app.connectors.lobsters_connector import LobstersConnector
from app.connectors.mastodon_connector import MastodonConnector
from app.connectors.mock_connector import MockConnector
from app.connectors.gdelt_connector import GdeltConnector
from app.connectors.news_connector import NewsRssConnector
from app.connectors.newsletter_connector import NewsletterRssConnector
from app.connectors.peertube_connector import PeerTubeConnector
from app.connectors.producthunt_connector import ProductHuntConnector
from app.connectors.reddit_stream_connector import RedditStreamConnector
from app.connectors.wikipedia_connector import WikipediaConnector
from app.connectors.youtube_connector import YouTubeConnector
from app.services import connector_health
from app.utils.http_errors import describe_error

# Active set matches the fast/heavy connector lists as specified:
#   fast:  Bluesky, Reddit, Mastodon, YouTube, HackerNews, Wikipedia
#          (X/Twitter has no connector -- no free streaming API available)
#          Bluesky and Reddit are now firehose/stream-backed (see
#          BlueskyFirehoseConnector / RedditStreamConnector) with the
#          original poll-based connectors kept internally as a fallback --
#          see app/streaming/ for the consumers and the always-on-process
#          caveat that comes with them.
#   heavy: Dev.to, News (RSS -- Google News/Bing/Al Jazeera feed templates
#          via NEWS_RSS_FEEDS, plus fixed CNN/BBC/NYT/Al Jazeera section
#          feeds and a Reuters-scoped Google News search -- see
#          major_outlet_rss_feeds / reuters_rss_workaround_template),
#          Hashnode
#          (LinkedIn has no connector -- no free API available)
#
# Extras -- not on either originally-requested list, but fully wired in and
# enabled: Discourse, Lobsters, Lemmy, PeerTube (no auth needed), and
# ProductHunt (only fires if PRODUCTHUNT_ACCESS_TOKEN is set -- see
# settings.producthunt_configured()). All 5 add real outbound HTTP calls to
# every search's connector fanout, on top of the 9 already active -- see the
# stability note in refresh_topic about connector_timeout_seconds /
# search_fetch_budget_seconds if this pushes total search latency up.
from app.models.db_models import PulseCard, SourceBreakdown, SourceItem, TopicSummary
from app.repositories.pulse_card_repository import PulseCardRepository
from app.repositories.source_item_repository import SourceItemRepository
from app.repositories.topic_repository import TopicRepository
from app.services.ai_service import AIService
from app.services.category_service import CATEGORY_OTHER, category_for_source
from app.services.cleaning_service import CleaningService
from app.services.normalization_service import NormalizationService, NormalizedItem
from app.services.pulse_card_service import (
    _NEWS_OUTLET_NAMES,
    PulseCardService,
    connector_family_for_source,
    display_label_for_source,
)
from app.database import get_session
from app.services.refresh_gate import RefreshBusy, gate  # noqa: F401  (RefreshBusy re-exported for callers)
from app.storage.object_store import ObjectStoreUnavailable, object_store
from app.utils.date_utils import parse_datetime
from app.utils.text_utils import best_sentence, clean_text, headline_and_brief, is_low_quality, trim_text


logger = logging.getLogger("kawn.aggregation")


@dataclass
class RefreshResult:
    topic_id: str
    # Sources with no live data AND no cache fallback this refresh — the
    # visible signal for what used to be a silently-incomplete card set.
    missing_sources: list[str]
    # Sources where live fetch failed/timed out/returned nothing, but a
    # cached copy from a previous heavy fetch was used to backfill instead.
    cached_sources: list[str]
    # source -> ISO timestamp the cached copy was written (only present for
    # entries in `cached_sources` — live sources are fresh as of this
    # request, so there's nothing meaningful to timestamp for them). Lets a
    # client show e.g. "Bluesky results are from 4 hours ago" instead of
    # just a generic "may be stale" note.
    source_freshness: dict[str, str]
    # Sources whose connector.enabled() returned False — deliberately
    # turned off, never attempted this round (not counted in
    # missing_sources, and never backfilled from cache).
    disabled_sources: list[str]
    # Where the time went (seconds), so a slow search can be diagnosed from the
    # response instead of guessed at. Keys: total, fetch, cache, db, ai, cards,
    # sources (per-connector durations), early_exit, stragglers.
    timings: dict = field(default_factory=dict)

    @property
    def partial(self) -> bool:
        return bool(self.missing_sources)


@dataclass
class PreviewCard:
    """A card built entirely from cached data, no live fetch or AI
    inference — used only to give a cold-start explorer topic something
    to render on first paint while a real refresh happens in the
    background. Deliberately not persisted to the DB: once the background
    refresh completes, the real (AI-scored) cards take over on the next
    load. `sentiment` is always "neutral" here since it's a placeholder,
    not a model output — set `is_preview=True` downstream so clients don't
    mistake it for real sentiment."""
    topic: str
    quote: str
    source: str
    source_url: str
    display_label: str
    language: str | None
    engagement_count: int | None
    published_at: datetime | None
    headline: str = ""
    brief: str = ""


def _normalized_items_from_cache_payload(
    source: str, topic_query: str, cache_payload: dict | None, *, limit: int
) -> list[NormalizedItem]:
    """Turn a raw heavy-fetch cache payload (`{"items": [...]}`) into
    NormalizedItems for one source. Shared by the search-refresh cache
    merge and the explorer cold-start preview path so both interpret the
    cache file format the same way."""
    cache_items = (cache_payload or {}).get("items") or []
    out: list[NormalizedItem] = []
    for raw in cache_items[:limit]:
        source_url = raw.get("source_url") or ""
        if not source_url:
            continue
        out.append(
            NormalizedItem(
                # Older cache files (written before per-item "source" was
                # tracked) don't have this key -- fall back to the
                # connector-level source so those entries still resolve to
                # something sensible ("News") instead of erroring.
                source=raw.get("source") or source,
                source_url=source_url,
                topic=topic_query,
                author=raw.get("author"),
                text=raw.get("text"),
                title=raw.get("title"),
                published_at=_parse_iso(raw.get("published_at")),
                engagement_count=raw.get("engagement_count"),
                language=raw.get("language"),
                external_id=raw.get("external_id"),
            )
        )
    return out


def _dedup_key(item: NormalizedItem) -> tuple[str, str]:
    """Stable identity for an item, used to merge live + cached results
    without double-counting the same post/article fetched from both.
    Prefers the connector's own external_id; falls back to the URL, which
    every connector guarantees is present (normalize() rejects items without
    one)."""
    if item.external_id:
        return (item.source, item.external_id)
    return (item.source, item.source_url)


# Fast-tier sources: searched live and directly. Every other source is
# slower/heavier, so its R2 cache copy is read in parallel with the live fetch.
_LIGHT_SOURCES = frozenset({"Bluesky", "Reddit", "Mastodon", "YouTube", "HackerNews", "Wikipedia"})


class AggregationService:
    def __init__(self) -> None:
        self.topic_repo = TopicRepository()
        self.source_repo = SourceItemRepository()
        self.card_repo = PulseCardRepository()

        self.normalizer = NormalizationService()
        self.cleaner = CleaningService()
        self.ai = AIService()
        self.card_builder = PulseCardService(self.ai)

        self.mock = MockConnector()
        self.bluesky = BlueskyFirehoseConnector()
        self.mastodon = MastodonConnector()
        self.devto = DevToConnector()
        self.wikipedia = WikipediaConnector()
        self.reddit = RedditStreamConnector()
        self.youtube = YouTubeConnector()
        self.news = NewsRssConnector()
        self.newsletter = NewsletterRssConnector()
        self.gdelt = GdeltConnector()
        self.hackernews = HackerNewsConnector()
        self.hashnode = HashnodeConnector()

        # Not on either originally-requested list, but wired in as extras.
        self.discourse = DiscourseConnector()
        self.lobsters = LobstersConnector()
        self.lemmy = LemmyConnector()
        self.peertube = PeerTubeConnector()
        self.producthunt = ProductHuntConnector()
        # Fire-and-forget tasks (R2 cache writes). asyncio only keeps weak
        # references to running tasks, so hold them until they finish.
        self._background_tasks: set[asyncio.Task] = set()

        # Single source of truth for which connectors are active, shared by
        # refresh_topic's live-fetch wave and build_cache_preview_cards'
        # cache-only read (the latter only needs the source names, not the
        # connector objects, but keeping one list means re-enabling a
        # connector here automatically covers both call sites).
        self.fetch_plan = [
            # -- fast tier --
            # Bluesky was pulled from this plan because its public search
            # endpoint answers 403 to anonymous callers. It is back, but
            # BlueskyConnector.enabled() is only true when BLUESKY_HANDLE and
            # BLUESKY_APP_PASSWORD are set (it logs in), so without them it is
            # skipped instantly and costs no latency - the reason it was
            # removed.
            (self.bluesky, "Bluesky"),
            (self.reddit, "Reddit"),
            (self.mastodon, "Mastodon"),
            (self.youtube, "YouTube"),
            (self.hackernews, "HackerNews"),
            (self.wikipedia, "Wikipedia"),
            # -- heavy tier --
            (self.devto, "DevTo"),
            (self.news, "News"),
            (self.newsletter, "Newsletter"),
            # News search across ~65 languages, for regional/non-English
            # coverage the fixed RSS outlets can't give. Spaced and cached
            # inside the connector (see gdelt_connector.py).
            (self.gdelt, "GDELT"),
            (self.hashnode, "Hashnode"),
            # -- extras --
            (self.discourse, "Discourse"),
            (self.lobsters, "Lobsters"),
            (self.lemmy, "Lemmy"),
            (self.peertube, "PeerTube"),
            (self.producthunt, "ProductHunt"),
        ]

    async def refresh_topic(
        self,
        session: AsyncSession,
        query: str,
        *,
        language: str | None = None,
        record_search: bool = True,
    ) -> RefreshResult:
        """User-triggered refresh (search, manual refresh).

        At most settings.max_concurrent_refreshes run at once process-wide;
        extra callers queue, and raise RefreshBusy if no slot frees up within
        settings.refresh_queue_timeout_seconds.
        """
        async with gate.user_slot():
            return await self._refresh_topic(session, query, language=language, record_search=record_search)

    async def refresh_in_background(self, query: str) -> RefreshResult | None:
        """Scheduler / cron-tick / explore-feed cold-start refresh.

        Opens its own session and never counts as search interest. Returns
        None (without doing any work) when the topic is already being
        refreshed, was attempted very recently, or the process is under
        memory pressure; also None if the refresh itself failed, which is
        logged. Safe to call as often as you like - that is the point: the
        explore feed used to queue a full refresh for every empty subject on
        every request.
        """
        skip = gate.try_begin_background(query)
        if skip:
            logger.info("background refresh of %r skipped: %s", query, skip)
            return None
        try:
            async with gate.background_slot():
                async with get_session() as session:
                    return await self._refresh_topic(session, query, record_search=False)
        except Exception:
            logger.warning("background refresh failed for topic=%r", query, exc_info=True)
            return None
        finally:
            gate.end_background(query)

    async def _refresh_topic(
        self,
        session: AsyncSession,
        query: str,
        *,
        language: str | None = None,
        record_search: bool = True,
    ) -> RefreshResult:
        t_start = time.monotonic()
        source_seconds: dict[str, float] = {}
        done_at: dict[str, float] = {}
        # Fetch from enabled connectors fully concurrently — no semaphore cap.
        # These used to be capped at max_concurrent_connectors (3) at a time,
        # so with 9 connectors in fetch_plan a search could spend two extra
        # queueing waves behind that cap before ever reaching the slowest
        # source. Firing every connector at once instead means every source
        # gets a chance to answer within the same window, which is what
        # actually gives a search request variety across sources — the
        # trade-off is a bigger simultaneous request burst, offset below by
        # a shorter per-connector timeout so a stalled connector can't hold
        # up the batch for long.
        per = max(5, settings.max_source_items_per_connector)

        async def _bounded_fetch(connector, fallback_source: str):
            t0 = time.monotonic()
            try:
                return await self._safe_fetch(connector, query, per, fallback_source=fallback_source, language=language)
            finally:
                done_at[fallback_source] = time.monotonic()
                source_seconds[fallback_source] = round(time.monotonic() - t0, 2)

        # Overall budget for this refresh's live-fetch stage. asyncio.gather
        # itself has no timeout, so without this a single connector whose own
        # http client is misbehaving (or the network being flaky) can stall
        # the whole search past _safe_fetch's per-connector timeout. wait_for
        # here is a backstop on top of the per-connector timeout below, not a
        # replacement for it.

        fetch_plan = self.fetch_plan

        # Know which connectors are actually enabled *before* deciding
        # whether to fall back to their R2 cache below. Without this, a
        # connector that's deliberately turned off (enabled() == False)
        # looks identical to one that just failed/timed out this round —
        # both come back with an empty live result — so it still got
        # backfilled from whatever was cached before it was disabled.
        # Disabling a source should mean it's actually gone, not silently
        # resurrected from stale cache.
        enabled_by_source: dict[str, bool] = {}
        for connector, fallback_source in fetch_plan:
            try:
                enabled_by_source[fallback_source] = bool(await connector.enabled())
            except Exception as e:
                logger.warning("%s.enabled() raised, treating as disabled: %s", fallback_source, e)
                enabled_by_source[fallback_source] = False

        t_fetch = time.monotonic()  # budget/grace clocks start with the fetches
        task_by_source: dict[str, asyncio.Task] = {
            fallback_source: asyncio.create_task(_bounded_fetch(connector, fallback_source))
            for connector, fallback_source in fetch_plan
        }

        # R2 (cache) and Neon (database) run IN PARALLEL with the live fetch:
        #  * the cache copy of every slower source is requested now, so it is
        #    already in hand when the live wave ends (before, the cache reads
        #    only started after the wave and added up to
        #    heavy_cache_read_timeout_seconds on top of it);
        #  * the topic row is upserted while the connectors are already
        #    running, which hides Neon's cold-start wake-up from the search.
        prefetch_by_source: dict[str, asyncio.Task] = {}
        if settings.parallel_cache_prefetch and settings.r2_configured():
            for _connector, source in fetch_plan:
                if source not in _LIGHT_SOURCES and enabled_by_source.get(source, True):
                    pre = asyncio.create_task(self._read_cached_source(source, query))
                    prefetch_by_source[source] = pre
                    # asyncio only keeps weak references to running tasks.
                    self._background_tasks.add(pre)
                    pre.add_done_callback(self._background_tasks.discard)

        try:
            topic = await self.topic_repo.upsert(session, query)
            if record_search:
                # Only real user-triggered refreshes (search, manual refresh)
                # count toward the priority-queue interest signal — see
                # TopicRepository.record_search.
                await self.topic_repo.record_search(session, topic)
        except BaseException:
            # Database unavailable: do not leave the fetches running.
            for _t in [*task_by_source.values(), *prefetch_by_source.values()]:
                _t.cancel()
            raise

        # Wait for the connectors, but not necessarily for ALL of them: once
        # enough different sources have produced results, give the rest only a
        # short grace period (see search_early_exit_min_sources in config).
        budget = settings.search_fetch_budget_seconds
        min_sources = settings.search_early_exit_min_sources
        grace = settings.search_straggler_grace_seconds
        pending = set(task_by_source.values())
        early_exit = False
        enough_at: float | None = None
        have_results: set[str] = set()
        name_of = {t: n for n, t in task_by_source.items()}
        while pending:
            now_ = time.monotonic()
            timeout = budget - (now_ - t_fetch)
            if enough_at is not None:
                timeout = min(timeout, grace - (now_ - enough_at))
            if timeout <= 0:
                early_exit = enough_at is not None and (now_ - t_fetch) < budget
                break
            finished, pending = await asyncio.wait(pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            if not finished:
                early_exit = enough_at is not None and (time.monotonic() - t_fetch) < budget
                break
            for t in finished:
                try:
                    if t.result():
                        have_results.add(name_of[t])
                except Exception:
                    pass
            if enough_at is None and min_sources > 0 and len(have_results) >= min_sources:
                times = sorted(done_at[n] for n in have_results if n in done_at)
                enough_at = times[min_sources - 1] if len(times) >= min_sources else time.monotonic()
        for t in pending:
            t.cancel()
        stragglers = [source for source, t in task_by_source.items() if t in pending]
        if pending:
            logger.warning(
                "refresh_topic stopped waiting after %.1fs (%s) for query=%r, skipping still-pending sources: %s",
                time.monotonic() - t_fetch, "early exit" if early_exit else f"budget {budget}s", query, stragglers,
            )
        fetch_seconds = time.monotonic() - t_fetch

        live_items_by_source: dict[str, list] = {}
        for source, t in task_by_source.items():
            if t in pending:
                live_items_by_source[source] = []
                continue
            try:
                live_items_by_source[source] = t.result()
            except Exception:
                # _safe_fetch catches ordinary connector errors itself, so
                # anything arriving here is a bug in the engine (e.g. a missing
                # function). Say so loudly instead of silently turning every
                # source into "empty", which looks like "no results found".
                logger.error(
                    "live fetch crashed for source=%s query=%r; treating it as empty",
                    source, query, exc_info=True,
                )
                live_items_by_source[source] = []

        raw_items: list = [item for batch in live_items_by_source.values() for item in batch]

        # NewsRssConnector now labels each item with its actual publisher
        # (BBC/CNN/Al Jazeera/...) rather than the generic connector name
        # "News", so item.source can no longer be used to route heavy-cache
        # writes back to the right connector -- _read_cached_source always
        # reads back under the connector's fallback_source ("News"). Track
        # that mapping by source_url (unique per item) before it's lost.
        connector_by_source_url: dict[str, str] = {
            item.source_url: source
            for source, batch in live_items_by_source.items()
            for item in batch
        }

        normalized = [self.normalizer.normalize(r) for r in raw_items]
        normalized_items = [n for n in normalized if n is not None]
        live_cleaned = self.cleaner.clean(normalized_items)

        # Heavy-fetch cache: persist exactly what live fetch produced, one
        # JSON file per source, to R2. Fire-and-forget — a slow or failed
        # cache write must never slow down or fail the search itself.
        # Deliberately only the *live* items, not cache-fallback items added
        # below — otherwise a stale cache entry would keep re-writing itself
        # with a fresh `fetched_at`, making it look newer than it is.
        persist_task = asyncio.create_task(self._persist_heavy_cache(topic.query, live_cleaned, connector_by_source_url))
        self._background_tasks.add(persist_task)
        persist_task.add_done_callback(self._background_tasks.discard)

        # Merge in cached data for any *enabled* source whose live fetch came
        # back empty (timed out, errored, or genuinely had nothing this
        # round). This is the fix for "cards sometimes incomplete": a
        # connector hiccup no longer means that source silently vanishes
        # from the card set this round, as long as *some* previous heavy
        # fetch has data for it. Sources still end up in `missing_sources`
        # when even the cache has nothing, so incompleteness is visible
        # instead of silent either way.
        #
        # Deliberately disabled sources (enabled_by_source[source] is
        # False) are excluded from both this merge *and* missing_sources —
        # they were never attempted, so they're not "missing" and must not
        # get quietly resurrected from whatever was cached before they were
        # turned off.
        cleaned = list(live_cleaned)
        seen_keys = {_dedup_key(it) for it in cleaned}
        empty_live_sources = [
            s for s, items in live_items_by_source.items()
            if not items and enabled_by_source.get(s, True)
        ]
        disabled_sources = [s for s, en in enabled_by_source.items() if not en]

        # Heavy-fetch cache reads, only for the sources whose live fetch came
        # back empty (typically a few, not all ~15). They used to be started
        # for every enabled source up front, in parallel with the live wave,
        # even though only the empty ones were ever used: ~10 wasted R2
        # round-trips per refresh, each one a live S3 client. They still run
        # concurrently with each other (bounded by r2_max_concurrency), so a
        # failed source costs one R2 round-trip, not one per source in turn.
        # Disabled sources are excluded - see the enabled_by_source comment.
        cache_task_by_source: dict[str, asyncio.Task] = {
            source: prefetch_by_source.get(source)
            or asyncio.create_task(self._read_cached_source(source, topic.query))
            for source in empty_live_sources
        }

        cached_sources: list[str] = []
        missing_sources: list[str] = []
        source_freshness: dict[str, str] = {}

        # ONE shared deadline for all the cache reads. This used to await them one
        # after another, each with its own timeout, so N slow reads cost N x the
        # timeout (5 slow sources = 10s) even though they were started together.
        t_cache = time.monotonic()
        if cache_task_by_source:
            await asyncio.wait(list(cache_task_by_source.values()), timeout=settings.heavy_cache_read_timeout_seconds)
        cache_seconds = time.monotonic() - t_cache

        for source in empty_live_sources:
            cache_task = cache_task_by_source.get(source)
            cache_payload = None
            if cache_task is not None:
                if cache_task.done() and not cache_task.cancelled():
                    try:
                        cache_payload = cache_task.result()
                    except Exception as e:
                        logger.warning("heavy cache read failed for source=%s topic=%r: %s", source, query, e)
                else:
                    cache_task.cancel()
                    logger.warning("heavy cache read timed out for source=%s topic=%r", source, query)

            cache_items = _normalized_items_from_cache_payload(source, topic.query, cache_payload, limit=per)
            added_any = False
            for item in cache_items:
                key = _dedup_key(item)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                cleaned.append(item)
                added_any = True

            if added_any:
                cached_sources.append(source)
                fetched_at = (cache_payload or {}).get("fetched_at")
                if fetched_at:
                    source_freshness[source] = fetched_at
            else:
                missing_sources.append(source)

        # Any cache reads for sources that turned out not to need them
        # (live succeeded) are still running in the background — let them
        # finish naturally rather than cancelling mid-flight; they're cheap
        # and cancelling a completed-or-nearly-complete GET buys nothing.

        # Store source items (ignore duplicates).
        db_items = [
            SourceItem(
                topic_id=topic.id,
                source=it.source,
                source_url=it.source_url,
                external_id=it.external_id,
                author=it.author,
                title=it.title,
                text=it.text,
                language=it.language,
                published_at=it.published_at,
                engagement_count=it.engagement_count,
            )
            for it in cleaned
        ]
        t_db = time.monotonic()
        await self.source_repo.bulk_upsert_ignore_duplicates(session, db_items)

        # Prune anything older than the freshness window so cards are only
        # ever built from roughly "this month" of content, instead of every
        # item ever fetched for this topic since it was first searched.
        cutoff = datetime.utcnow() - timedelta(days=settings.source_freshness_days)
        await self.source_repo.delete_older_than(session, topic.id, cutoff)

        # Reload a larger raw pool ordered by recency, then cap how many items
        # any single source can contribute. Without this, a source that keeps
        # producing genuinely new items on every refresh (News) keeps pushing
        # fresh rows to the top of "most recently inserted", which over many
        # refreshes crowds sources with a fixed, static result set (Wikipedia,
        # Discourse, ProductHunt, etc.) out of the window entirely — even
        # though those items are still well within the freshness window.
        # The per-source cap is applied in SQL (ROW_NUMBER per connector
        # family) so only the rows actually used are loaded, instead of
        # pulling up to 2000 full rows per topic into memory and trimming
        # them in Python. _balance_by_source below is kept as a cheap
        # no-op safety net that also guarantees the final ordering.
        raw_pool = await self.source_repo.list_balanced_for_topic(
            session,
            topic.id,
            per_source_cap=settings.max_source_items_per_connector,
            news_outlet_names=_NEWS_OUTLET_NAMES,
        )
        all_items = _balance_by_source(raw_pool, per_source_cap=settings.max_source_items_per_connector)
        ai_texts = [trim_text(i.text or i.title or "", max_len=240) for i in all_items if (i.text or i.title)]

        # analyze_topic runs real model inference (sentiment over up to 60
        # texts, summarization over up to 40) when the transformers models
        # are loaded — synchronous, CPU-bound calls. Run off the event loop
        # so a slow/heavy search doesn't freeze the whole process for every
        # other concurrent request (including unrelated health checks and
        # the cron-tick endpoint) for the duration of inference.
        db_seconds = time.monotonic() - t_db
        t_ai = time.monotonic()
        ai_res = await asyncio.to_thread(self.ai.analyze_topic, topic.query, ai_texts)
        ai_seconds = time.monotonic() - t_ai

        # Upsert TopicSummary
        themes_json = self.ai.dumps_themes(ai_res.themes)
        summary = await _upsert_summary(
            session,
            topic_id=topic.id,
            summary_text=ai_res.summary_text,
            sentiment_label=ai_res.sentiment_label,
            sentiment_score=ai_res.sentiment_score,
            breakdown=ai_res.breakdown,
            themes_json=themes_json,
        )

        # Rebuild pulse cards for a clean MVP experience.
        t_cards = time.monotonic()
        await self.card_repo.delete_for_topic(session, topic.id)

        # Map items into NormalizedItem-like shape for card builder.
        normalized_for_cards = [
            NormalizedItem(
                source=i.source,
                source_url=i.source_url,
                topic=topic.query,
                author=i.author,
                text=i.text,
                title=i.title,
                published_at=i.published_at,
                engagement_count=i.engagement_count,
                language=i.language,
                external_id=i.external_id,
            )
            for i in all_items
        ]

        # build_cards also runs blocking sentiment inference internally (per
        # candidate card, up to max_cards*2 texts) — same reasoning as above.
        drafts = await asyncio.to_thread(
            self.card_builder.build_cards,
            topic.query,
            normalized_for_cards,
            max_cards=settings.pulse_cards_per_topic,
        )

        cards: list[PulseCard] = []
        for d in drafts:
            if d.source_index < 0 or d.source_index >= len(all_items):
                continue
            src = all_items[d.source_index]
            cards.append(
                PulseCard(
                    topic_id=topic.id,
                    source_item_id=src.id,
                    quote=d.quote,
                    source=src.source,
                    theme=d.theme,
                    sentiment=d.sentiment,
                    language=src.language,
                    source_url=src.source_url,
                    engagement_count=src.engagement_count,
                    published_at=src.published_at,
                    display_label=d.display_label,
                )
            )

        await self.card_repo.bulk_create(session, cards)

        # Upsert per-source breakdown
        item_counts = await self.source_repo.count_by_source(session, topic.id)
        card_counts = await self.card_repo.count_by_source(session, topic.id)
        await _upsert_source_breakdown(session, topic.id, item_counts, card_counts)

        # Touch topic timestamp
        topic.updated_at = datetime.utcnow()
        session.add(topic)
        await session.commit()

        timings = {
            "total": round(time.monotonic() - t_start, 2),
            "fetch": round(fetch_seconds, 2),
            "cache": round(cache_seconds, 2),
            "db": round(db_seconds, 2),
            "ai": round(ai_seconds, 2),
            "cards": round(time.monotonic() - t_cards, 2),
            "sources": dict(sorted(source_seconds.items(), key=lambda kv: -kv[1])),
            "early_exit": early_exit,
            "stragglers": stragglers,
        }
        logger.info("refresh_topic %r timings: %s", query, timings)

        return RefreshResult(
            topic_id=topic.id,
            missing_sources=missing_sources,
            cached_sources=cached_sources,
            source_freshness=source_freshness,
            disabled_sources=disabled_sources,
            timings=timings,
        )

    async def _read_cached_source(self, source: str, topic: str) -> dict | None:
        """Read one source's heavy-fetch cache file. Returns the raw payload
        dict (`source`, `topic`, `fetched_at`, `items`) or None on any miss
        or failure — callers treat that the same as "nothing cached"."""
        try:
            return await object_store.get_json(source, topic)
        except ObjectStoreUnavailable:
            return None

    async def build_cache_preview_cards(self, topic_query: str, *, max_cards: int = 8) -> list[PreviewCard]:
        """Explorer's cold-start instant-paint: for a topic with no cards
        in Postgres yet, build a preview card set straight from whatever's
        already sitting in the R2 heavy-fetch cache — no live fetch, no AI
        inference, so this is cheap enough to run inline in a GET request.
        Returns [] immediately if R2 isn't configured or nothing's cached
        yet, which is exactly today's cold-start behavior (empty this
        round, populated by the background refresh for next time) — so
        this is a pure addition with no regression risk for that case.

        Deliberately separate from refresh_topic's cache-merge path: that
        one merges cache into a *live* fetch and needs the full dedup /
        missing-sources bookkeeping; this one has no live data to merge
        against and skips AI, so it doesn't fit that method's shape.
        """
        if not settings.r2_configured():
            return []

        source_names = [name for _, name in self.fetch_plan]
        read_tasks = {name: asyncio.create_task(self._read_cached_source(name, topic_query)) for name in source_names}

        # Bounded the same way the search merge path bounds a cache read —
        # these are cheap R2 GETs, but explorer is a GET the client expects
        # to be fast, so a slow/hanging R2 must not block the feed.
        done, pending = await asyncio.wait(list(read_tasks.values()), timeout=settings.heavy_cache_read_timeout_seconds)
        for t in pending:
            t.cancel()

        items: list[NormalizedItem] = []
        seen_keys: set[tuple[str, str]] = set()
        for source, task in read_tasks.items():
            if task in pending:
                continue
            try:
                payload = task.result()
            except Exception:
                continue
            for item in _normalized_items_from_cache_payload(source, topic_query, payload, limit=max_cards * 2):
                key = _dedup_key(item)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                items.append(item)

        if not items:
            return []

        # Same round-robin-across-sources shape as PulseCardService.build_cards,
        # capping "other" sources (e.g. Wikipedia) so social and newsletter cards
        # stay well represented in previews.
        by_source: dict[str, list[NormalizedItem]] = {}
        for it in items:
            by_source.setdefault(connector_family_for_source(it.source), []).append(it)

        primary_sources = sorted(
            (s for s in by_source if category_for_source(s) != CATEGORY_OTHER),
            key=lambda s: -len(by_source[s]),
        )
        other_sources = sorted(
            (s for s in by_source if category_for_source(s) == CATEGORY_OTHER),
            key=lambda s: -len(by_source[s]),
        )
        picked: list[NormalizedItem] = []

        def _rr(sources: list[str], target_len: int, per_limit: int | None = None) -> None:
            if not sources:
                return
            cursors = {s: 0 for s in sources}
            while len(picked) < target_len:
                progressed = False
                for src in sources:
                    cap = len(by_source[src]) if per_limit is None else min(len(by_source[src]), per_limit)
                    if cursors[src] < cap:
                        picked.append(by_source[src][cursors[src]])
                        cursors[src] += 1
                        progressed = True
                        if len(picked) >= target_len:
                            break
                if not progressed:
                    break

        if primary_sources:
            _rr(primary_sources, max_cards * 2)
            _rr(other_sources, max_cards * 2, per_limit=max(2, max_cards // 8))
        else:
            _rr(other_sources, max_cards * 2)

        drafts: list[PreviewCard] = []
        for it in picked:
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

            headline, brief = headline_and_brief(it.title, it.text)
            drafts.append(
                PreviewCard(
                    headline=headline,
                    brief=brief,
                    topic=topic_query,
                    quote=quote,
                    source=it.source,
                    source_url=it.source_url,
                    display_label=display_label_for_source(it.source),
                    language=it.language,
                    engagement_count=it.engagement_count,
                    published_at=it.published_at,
                )
            )
            if len(drafts) >= max_cards:
                break

        return drafts

    async def _persist_heavy_cache(
        self, topic: str, items: list, connector_by_source_url: dict[str, str] | None = None
    ) -> None:
        if not settings.r2_configured():
            return

        connector_by_source_url = connector_by_source_url or {}
        by_source: dict[str, list] = {}
        for it in items:
            # Cache key is the connector's own identity (e.g. "News"), not
            # the item's display source (e.g. "BBC") -- see refresh_topic's
            # connector_by_source_url comment. Falls back to it.source for
            # any caller that doesn't pass the map.
            cache_key = connector_by_source_url.get(it.source_url, it.source)
            by_source.setdefault(cache_key, []).append(it)

        async def _write_source(source: str, source_items: list) -> None:
            payload = [
                {
                    "source": i.source,
                    "source_url": i.source_url,
                    "author": i.author,
                    "text": i.text,
                    "title": i.title,
                    "published_at": i.published_at.isoformat() if i.published_at else None,
                    "engagement_count": i.engagement_count,
                    "language": i.language,
                    "external_id": i.external_id,
                }
                for i in source_items
            ]
            try:
                await object_store.put_json(source, topic, payload)
            except ObjectStoreUnavailable:
                pass
            except Exception as e:
                logger.warning("heavy cache write failed for source=%s topic=%r: %s", source, topic, e)

        await asyncio.gather(*(_write_source(s, its) for s, its in by_source.items()), return_exceptions=True)

    async def _safe_fetch(self, connector, topic: str, limit: int, *, fallback_source: str, language: str | None = None) -> list:
        # Mock mode is checked first: every connector's enabled() except
        # NewsRssConnector is gated by `not settings.enable_mock_data`, so
        # checking connector.enabled() before this would short-circuit 13 of
        # 14 connectors to an empty list unconditionally while mock mode is
        # on -- only News (whose enabled() ignores mock mode) ever returned
        # anything. That's what was actually happening: local/dev testing
        # with ENABLE_MOCK_DATA=true (the .env.example default) silently
        # only ever populated News, no matter how many connectors were wired
        # into fetch_plan. Mock mode's whole purpose is to simulate every
        # source having data for UI/testing regardless of real
        # configuration -- see the README's documented behavior -- so it
        # must bypass each connector's own enabled() the same way it always
        # bypasses real credentials.
        #
        # A prior attempt fixed this the other way around (enabled() first)
        # to make disabled_sources' bookkeeping agree with what mock mode
        # actually returned. That bookkeeping is computed independently in
        # refresh_topic's enabled_by_source loop before this method ever
        # runs, so it's unaffected by this ordering -- reverting the check
        # order here only restores mock data, it doesn't reintroduce the
        # inconsistency that earlier change was trying to solve.
        if settings.enable_mock_data:
            return [i for i in (await self.mock.fetch(topic, limit=limit, language=language)) if i.source == fallback_source][:limit]

        if not (await connector.enabled()):
            return []

        cooldown_left = connector_health.breaker_open_for(fallback_source)
        if cooldown_left is not None:
            logger.info("%s skipped: failing repeatedly, retrying in %.0fs", fallback_source, cooldown_left)
            return []

        started = time.monotonic()
        try:
            items = await asyncio.wait_for(
                connector.fetch(topic, limit=limit, language=language),
                timeout=settings.connector_timeout_seconds,
            )
            result = items[:limit] if items else []
            connector_health.record_success(fallback_source, len(result), started)
            return result
        except asyncio.TimeoutError:
            logger.warning(
                "%s timed out after %ss for query=%r",
                fallback_source, settings.connector_timeout_seconds, topic,
            )
            connector_health.record_failure(
                fallback_source, describe_error(asyncio.TimeoutError()), started, timed_out=True
            )
            return []
        except Exception as e:
            # describe_error never includes a URL query string, so a source
            # that carries a credential in its URL can't leak it into logs.
            info = describe_error(e)
            logger.warning("%s fetch failed for query=%r: [%s] %s", fallback_source, topic, info.kind, info.message)
            connector_health.record_failure(fallback_source, info, started)
            return []


def _parse_iso(value: str | None) -> datetime | None:
    # Delegates to the codebase's shared parser (app.utils.date_utils),
    # which normalizes any tz-aware input to naive UTC. Cached items'
    # published_at strings can carry a timezone offset (real connectors
    # produce tz-aware datetimes; _persist_heavy_cache writes whatever
    # they gave us via .isoformat()), and mixing a tz-aware value here
    # with the naive `cutoff` in SourceItemRepository.delete_older_than
    # raises "can't compare offset-naive and offset-aware datetimes" the
    # moment SQLAlchemy evaluates that delete in-Python against a
    # pending object in the same session — this bit only with real
    # tz-aware data, not the naive mock-data timestamps used to smoke
    # test this path before.
    return parse_datetime(value)


def _balance_by_source(items: list, *, per_source_cap: int) -> list:
    """Cap how many items any single source contributes, keeping each
    source's most recent items, then merge back together sorted by recency.
    Prevents a high-volume source (e.g. News, which finds new unique items
    on every refresh) from crowding lower-volume sources out entirely.

    Grouped by connector family (connector_family_for_source), not the raw
    per-item source string: NewsRssConnector now labels items with the real
    outlet (BBC/CNN/Al Jazeera/...), and without collapsing those back to
    one "News" bucket here, the News tier alone could claim
    len(outlets) * per_source_cap items instead of one cap's worth.
    """
    by_source: dict[str, list] = {}
    for it in items:
        by_source.setdefault(connector_family_for_source(it.source), []).append(it)

    capped: list = []
    for src_items in by_source.values():
        capped.extend(src_items[:per_source_cap])

    capped.sort(key=lambda i: i.created_at, reverse=True)
    return capped


async def _upsert_summary(
    session: AsyncSession,
    *,
    topic_id: str,
    summary_text: str,
    sentiment_label: str,
    sentiment_score: float,
    breakdown: dict[str, float],
    themes_json: str,
) -> TopicSummary:
    from sqlalchemy import select

    res = await session.execute(select(TopicSummary).where(TopicSummary.topic_id == topic_id))
    existing = res.scalar_one_or_none()
    now = datetime.utcnow()
    if existing:
        existing.summary_text = summary_text
        existing.sentiment_label = sentiment_label
        existing.sentiment_score = sentiment_score
        existing.sentiment_positive = float(breakdown.get("positive", 0.0))
        existing.sentiment_neutral = float(breakdown.get("neutral", 0.0))
        existing.sentiment_negative = float(breakdown.get("negative", 0.0))
        existing.themes_json = themes_json
        existing.updated_at = now
        session.add(existing)
        await session.flush()
        return existing

    ts = TopicSummary(
        topic_id=topic_id,
        summary_text=summary_text,
        sentiment_label=sentiment_label,
        sentiment_score=sentiment_score,
        sentiment_positive=float(breakdown.get("positive", 0.0)),
        sentiment_neutral=float(breakdown.get("neutral", 0.0)),
        sentiment_negative=float(breakdown.get("negative", 0.0)),
        themes_json=themes_json,
        updated_at=now,
    )
    session.add(ts)
    await session.flush()
    return ts


async def _upsert_source_breakdown(
    session: AsyncSession,
    topic_id: str,
    item_counts: dict[str, int],
    card_counts: dict[str, int],
) -> None:
    from sqlalchemy import select

    sources = set(item_counts.keys()) | set(card_counts.keys()) | {
        "Reddit", "YouTube", "News", "Bluesky", "HackerNews", "Lemmy", "Mastodon",
        "DevTo", "Hashnode", "Lobsters", "PeerTube", "ProductHunt", "Wikipedia", "Discourse",
    }
    now = datetime.utcnow()
    # ONE query for every existing row of this topic. This used to run one
    # SELECT per source (~14+ sequential round-trips to the remote database
    # on every search); with Neon at tens of ms per round-trip that was a
    # fixed cost of up to a second on each refresh.
    res = await session.execute(select(SourceBreakdown).where(SourceBreakdown.topic_id == topic_id))
    existing_by_source = {row.source: row for row in res.scalars().all()}
    for src in sources:
        existing = existing_by_source.get(src)
        if existing:
            existing.item_count = int(item_counts.get(src, 0))
            existing.card_count = int(card_counts.get(src, 0))
            existing.updated_at = now
            session.add(existing)
            continue

        session.add(
            SourceBreakdown(
                topic_id=topic_id,
                source=src,
                item_count=int(item_counts.get(src, 0)),
                card_count=int(card_counts.get(src, 0)),
                updated_at=now,
            )
        )
