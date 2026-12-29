from __future__ import annotations

import asyncio
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query, BackgroundTasks
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models.db_models import Topic as TopicDB
from app.models.db_models import TopicSummary as TopicSummaryDB
from app.models.schemas import (
    PulseCard as PulseCardSchema,
    SearchRequest,
    SearchResponse,
    SentimentBreakdown,
    SourceBreakdownItem,
    Topic as TopicSchema,
    TopicSummary as TopicSummarySchema,
)
from app.repositories.pulse_card_repository import PulseCardRepository
from app.repositories.source_item_repository import SourceItemRepository
from app.utils.text_utils import headline_and_brief
from app.services.category_service import (
    CATEGORY_NEWSLETTER,
    CATEGORY_OTHER,
    CATEGORY_SOCIAL,
    TAB_ALL,
    annotate_and_filter,
    normalize_tab,
)
from app.services.feed_diversity import mix_feed
from app.services.outlet_registry import filter_visible_cards
from app.repositories.topic_repository import TopicRepository
from app.services.aggregation_service import AggregationService
from app.services.refresh_gate import RefreshBusy
from app.services.ai_service import AIService

router = APIRouter(prefix="/api/topics", tags=["topics"])

topic_repo = TopicRepository()
card_repo = PulseCardRepository()
source_repo = SourceItemRepository()
aggregation = AggregationService()
ai = AIService()


async def _session_dep() -> AsyncSession:
    async with get_session() as s:
        yield s


def _topic_schema(t: TopicDB) -> TopicSchema:
    return TopicSchema(id=t.id, query=t.query, created_at=t.created_at, updated_at=t.updated_at)


async def _get_summary(session: AsyncSession, topic_id: str) -> TopicSummaryDB | None:
    from sqlalchemy import select

    res = await session.execute(select(TopicSummaryDB).where(TopicSummaryDB.topic_id == topic_id))
    return res.scalar_one_or_none()


async def _get_source_breakdown(session: AsyncSession, topic_id: str) -> list[SourceBreakdownItem]:
    from sqlalchemy import select

    from app.models.db_models import SourceBreakdown

    res = await session.execute(select(SourceBreakdown).where(SourceBreakdown.topic_id == topic_id))
    rows = list(res.scalars().all())
    return [SourceBreakdownItem(source=r.source, item_count=r.item_count, card_count=r.card_count) for r in rows]


def _summary_schema(s: TopicSummaryDB) -> TopicSummarySchema:
    themes = ai.loads_themes(s.themes_json)
    breakdown = SentimentBreakdown(
        positive=float(s.sentiment_positive or 0.0),
        neutral=float(s.sentiment_neutral or 0.0),
        negative=float(s.sentiment_negative or 0.0),
    )
    return TopicSummarySchema(
        topic_id=s.topic_id,
        summary_text=s.summary_text,
        sentiment_label=s.sentiment_label,  # type: ignore[arg-type]
        sentiment_score=float(s.sentiment_score or 0.0),
        sentiment_breakdown=breakdown,
        themes=themes,
        updated_at=s.updated_at,
    )


_query_locks: dict[str, asyncio.Lock] = {}


def _query_lock(query: str) -> asyncio.Lock:
    """One lock per normalized query, so identical searches arriving together
    (double click, a retry after a slow response) run one live refresh and the
    rest are answered from its result instead of each doing a full fetch."""
    key = query.strip().lower()
    lock = _query_locks.get(key)
    if lock is None:
        if len(_query_locks) > 500:  # bounded: drop locks nobody holds
            for k in [k for k, v in _query_locks.items() if not v.locked()]:
                _query_locks.pop(k, None)
        lock = _query_locks[key] = asyncio.Lock()
    return lock


# Language each query was last refreshed live with (None = no language asked).
# Lets a repeat search that names the SAME language use the instant cache
# instead of always going live (which cost every such search 8-10s). It is
# in-memory on purpose: after a restart the first search simply goes live.
_last_live_language: dict[str, str | None] = {}


async def _with_headlines(session: AsyncSession, cards_db: list, cards: list) -> list:
    """Fill headline/brief on DB-backed cards from their source items."""
    rows = await source_repo.titles_and_texts(session, [c.source_item_id for c in cards_db])
    by_card = {c.id: rows.get(c.source_item_id) for c in cards_db}
    for card in cards:
        title, text = by_card.get(card.id) or (None, card.quote)
        card.headline, card.brief = headline_and_brief(title, text)
    return cards


async def _search_response(
    session: AsyncSession, req: SearchRequest, topic: TopicDB, summary: TopicSummaryDB, meta: dict
) -> SearchResponse:
    cards_db = await card_repo.list_for_topic(session, topic.id, page=1, page_size=60)
    cards = [
        PulseCardSchema(
            id=c.id,
            topic=topic.query,
            quote=c.quote,
            source=c.source,
            sentiment=c.sentiment,  # type: ignore[arg-type]
            theme=c.theme,
            language=c.language,
            source_url=c.source_url,
            engagement_count=c.engagement_count,
            published_at=c.published_at,
            display_label=c.display_label,
            created_at=c.created_at,
        )
        for c in cards_db
    ]
    await _with_headlines(session, cards_db, cards)
    stored = len(cards)
    visible = filter_visible_cards(cards, req.country)
    cards = annotate_and_filter(visible, req.country, req.category)
    # One line per search so "the app shows nothing" can be traced from the
    # server log: were there no stored cards, or did country/tab filtering
    # remove them all?
    logging.getLogger("kawn.search").log(
        logging.INFO if cards else logging.WARNING,
        "search %r instant=%s country=%s category=%s stored=%d after_country=%d returned=%d",
        topic.query, meta.get("instant_cache"), req.country, req.category, stored, len(visible), len(cards),
    )
    breakdown = await _get_source_breakdown(session, topic.id)
    return SearchResponse(
        topic=_topic_schema(topic),
        summary=_summary_schema(summary),
        source_breakdown=breakdown,
        cards=cards,
        meta=meta,
    )

# --- live refresh as a background task -------------------------------------
# The live refresh runs as its own task with its own database session, so it
# is NOT tied to the request: if the request returns early (deadline) or the
# client disconnects, the refresh still finishes and stores its result.
_live_tasks: dict[tuple[str, str | None], asyncio.Task] = {}


async def _run_live_refresh(query: str, language: str | None):
    async with get_session() as s:
        result = await aggregation.refresh_topic(s, query, language=language)
    _last_live_language[query] = language
    if len(_last_live_language) > 2000:
        _last_live_language.pop(next(iter(_last_live_language)), None)
    return result


def _start_live_refresh(query: str, language: str | None) -> asyncio.Task:
    """Start (or join) the live refresh for this query+language."""
    key = (query.strip().lower(), language)
    task = _live_tasks.get(key)
    if task is not None and not task.done():
        return task
    task = asyncio.create_task(_run_live_refresh(query, language))
    _live_tasks[key] = task

    def _finished(t: asyncio.Task) -> None:
        if _live_tasks.get(key) is t:
            _live_tasks.pop(key, None)
        if not t.cancelled():
            exc = t.exception()  # also marks it retrieved
            if exc is not None and not isinstance(exc, RefreshBusy):
                logging.getLogger("kawn.search").warning(
                    "background live refresh failed for %r: %r", query, exc
                )

    task.add_done_callback(_finished)
    return task


def _live_pending(query: str, language: str | None) -> bool:
    t = _live_tasks.get((query.strip().lower(), language))
    return t is not None and not t.done()


async def _stored_response(session: AsyncSession, req: SearchRequest, query: str) -> SearchResponse | None:
    """What we can answer with right now while live is still running:
    1) cards already in the database, else 2) the R2 backup files.
    None if neither has anything."""
    from app.config import settings

    existing = await topic_repo.get_by_query(session, query)
    if existing:
        summary = await _get_summary(session, existing.id)
        if summary and await card_repo.count_for_topic(session, existing.id) > 0:
            age = (datetime.utcnow() - existing.updated_at).total_seconds() if existing.updated_at else 1e9
            resp = await _search_response(
                session, req, existing, summary,
                {"refreshed": False, "instant_cache": False, "pending_refresh": True,
                 "stored_from": "database", "age_seconds": round(age, 1), "language": None},
            )
            if resp.cards:
                return resp

    if not settings.r2_configured():
        return None
    try:
        previews = await aggregation.build_cache_preview_cards(query, max_cards=settings.pulse_cards_per_topic)
    except Exception:
        previews = []
    if not previews:
        return None

    # Same sentiment service the normal cards use (VADER in production: cheap,
    # no model to load; non-English text comes out neutral). Off the event loop.
    try:
        results = await asyncio.to_thread(
            aggregation.ai.sentiment.analyze, [(p.quote or "")[:240] for p in previews]
        )
        sent = [r.label if r.label in ("positive", "neutral", "negative") else "neutral" for r in results]
    except Exception:
        sent = []
    sent = (sent + ["neutral"] * len(previews))[: len(previews)]

    now = datetime.utcnow()
    topic_id = existing.id if existing else f"pending:{query.strip().lower()}"
    cards = [
        PulseCardSchema(
            id=f"preview:{p.source}:{p.source_url}", topic=query, quote=p.quote, headline=p.headline, brief=p.brief, source=p.source,
            sentiment=sent[i], theme=None, language=p.language, source_url=p.source_url,
            engagement_count=p.engagement_count, published_at=p.published_at,
            display_label=p.display_label, created_at=p.published_at or now, is_preview=True,
        )
        for i, p in enumerate(previews)
    ]
    cards = annotate_and_filter(filter_visible_cards(cards, req.country), req.country, req.category)
    if not cards:
        return None
    counts = {k: sum(1 for c in cards if c.sentiment == k) for k in ("positive", "neutral", "negative")}
    total = max(1, sum(counts.values()))
    dominant = max(counts.items(), key=lambda kv: kv[1])[0]
    return SearchResponse(
        topic=TopicSchema(
            id=topic_id, query=query,
            created_at=existing.created_at if existing else now,
            updated_at=existing.updated_at if existing and existing.updated_at else now,
        ),
        summary=TopicSummarySchema(
            topic_id=topic_id, summary_text="", sentiment_label=dominant,
            sentiment_score=round(counts[dominant] / total, 4),
            sentiment_breakdown=SentimentBreakdown(**{k: round(v / total, 4) for k, v in counts.items()}),
            themes=[], updated_at=now,
        ),
        source_breakdown=[],
        cards=cards,
        meta={"refreshed": False, "instant_cache": False, "pending_refresh": True,
              "stored_from": "r2", "preview": True, "language": None},
    )


@router.get("/search-status")
async def search_status(query: str = Query(min_length=1, max_length=160), language: str | None = Query(default=None, max_length=8)) -> dict:
    """Is a live refresh for this search still running? The UI polls this after
    a response flagged pending_refresh, then repeats the search (now instant)."""
    q = query.strip()
    return {"pending": _live_pending(q, language or None)}


@router.post("/search", response_model=SearchResponse)
async def search_topic(
    req: SearchRequest,
    background_tasks: BackgroundTasks,
    session: AsyncSession = Depends(_session_dep),
) -> SearchResponse:
    import logging

    from app.config import settings

    logger = logging.getLogger("kawn.search")
    query = req.query.strip()
    language = req.language or None

    async with _query_lock(query):
        # Fast path: a topic that already has cards is answered from the
        # database right away. A live refresh fans out to ~15 sources and takes
        # 8-10s, which is what made every repeat search feel broken. If the
        # stored result is older than search_cache_fresh_seconds it is still
        # returned now, and refreshed in the background for next time. The
        # same filters (country gating, tab) are applied as on the live path.
        # A search that names a language always goes live, since language
        # changes what the news sources return.
        # A search that names a language only uses the cache when the stored
        # result was itself fetched in that language, since language changes
        # what the news sources return.
        if settings.search_instant_cache_enabled and (
            not language or _last_live_language.get(query) == language
        ):
            existing = await topic_repo.get_by_query(session, query)
            if existing:
                summary = await _get_summary(session, existing.id)
                if summary and await card_repo.count_for_topic(session, existing.id) > 0:
                    age = (datetime.utcnow() - existing.updated_at).total_seconds() if existing.updated_at else 1e9
                    if age > settings.search_cache_fresh_seconds:
                        background_tasks.add_task(Backgroundrefresh, query)
                    await topic_repo.record_search(session, existing)
                    return await _search_response(
                        session, req, existing, summary,
                        {"refreshed": False, "instant_cache": True, "age_seconds": round(age, 1), "language": None},
                    )

        task = _start_live_refresh(query, language)
        deadline = settings.search_return_deadline_seconds
        if deadline > 0:
            done, _ = await asyncio.wait({task}, timeout=deadline)
            if not done:
                # Live is still running (it keeps going in the background).
                # Answer now from what is already stored, if there is any.
                early = await _stored_response(session, req, query)
                if early is not None:
                    return early
        # Nothing stored to show (or cutoff disabled): wait for the live result.
        await asyncio.wait({task})
        try:
            refresh_result = task.result()
        except RefreshBusy:
            raise HTTPException(
                status_code=503,
                detail="The server is busy refreshing other topics; please retry in a few seconds.",
                headers={"Retry-After": "10"},
            )
        except Exception as e:
            logger.exception("refresh_topic failed for query=%r language=%r", query, language)
            raise HTTPException(status_code=500, detail=f"refresh_topic failed: {type(e).__name__}: {e}")

        await session.commit()  # end any old read snapshot so we see the task's writes
        topic = await topic_repo.get_by_id(session, refresh_result.topic_id)
        if not topic:
            raise HTTPException(status_code=500, detail="Topic not created")
        summary = await _get_summary(session, refresh_result.topic_id)
        if not summary:
            raise HTTPException(status_code=500, detail="Summary not created")

        return await _search_response(
            session, req, topic, summary,
            {
                "refreshed": True,
                "instant_cache": False,
                "language": language,
                "partial": refresh_result.partial,
                "missing_sources": refresh_result.missing_sources,
                "cached_sources": refresh_result.cached_sources,
                "source_freshness": refresh_result.source_freshness,
                "disabled_sources": refresh_result.disabled_sources,
                "timings": refresh_result.timings,
            },
        )


from pydantic import BaseModel

class Bulkcardsrequest(BaseModel):
    topic_ids: list[str]
    page: int = 1
    limit_per_topic: int = 5


async def Backgroundrefresh(query: str):
    # Every explore-feed request queues this for each Discover subject that
    # still has no cards. refresh_in_background skips a subject that is
    # already being refreshed or was tried within the last few minutes, so a
    # busy feed (or a subject that keeps failing and so keeps showing zero
    # cards) can no longer stack up dozens of full 15-source refreshes.
    await aggregation.refresh_in_background(query)


def _balance_explore_cards_per_topic(
    cards: list[PulseCardSchema],
    tab: str,
    page: int = 1,
) -> list[PulseCardSchema]:
    """Keep a rich, balanced page of cards per topic in Explore.

    Without per-category quotas on tab=="all", high-volume sources (News,
    Wikipedia) take every per-topic slot and leave Social media / Newsletters
    with only a handful of cards across the whole feed. Paginating after
    category balancing lets pull-up load-more reveal deeper unseen cards per
    topic without repeating page 1.
    """
    by_topic: dict[str, list[PulseCardSchema]] = {}
    for c in cards:
        by_topic.setdefault(c.topic, []).append(c)

    page = max(1, page)
    selected: list[PulseCardSchema] = []
    if tab != TAB_ALL:
        per_topic = 12
        start = (page - 1) * per_topic
        end = start + per_topic
        for topic_cards in by_topic.values():
            selected.extend(topic_cards[start:end])
        return selected

    per_topic_all = 14
    start = (page - 1) * per_topic_all
    end = start + per_topic_all

    for topic_cards in by_topic.values():
        newsletters = [c for c in topic_cards if c.category == CATEGORY_NEWSLETTER]
        socials = [c for c in topic_cards if c.category == CATEGORY_SOCIAL]
        others = [c for c in topic_cards if c.category == CATEGORY_OTHER]

        ordered: list[PulseCardSchema] = []
        n_idx = s_idx = o_idx = 0
        # Build 14-card balanced rounds (6 newsletters, 6 socials, 2 others),
        # filling remaining room in each round from leftover pools.
        while n_idx < len(newsletters) or s_idx < len(socials) or o_idx < len(others):
            round_items: list[PulseCardSchema] = []
            round_items.extend(newsletters[n_idx : n_idx + 6])
            n_idx = min(len(newsletters), n_idx + 6)
            round_items.extend(socials[s_idx : s_idx + 6])
            s_idx = min(len(socials), s_idx + 6)
            round_items.extend(others[o_idx : o_idx + 2])
            o_idx = min(len(others), o_idx + 2)

            while len(round_items) < per_topic_all:
                if s_idx < len(socials):
                    round_items.append(socials[s_idx])
                    s_idx += 1
                elif n_idx < len(newsletters):
                    round_items.append(newsletters[n_idx])
                    n_idx += 1
                elif o_idx < len(others):
                    round_items.append(others[o_idx])
                    o_idx += 1
                else:
                    break
            ordered.extend(round_items)

        selected.extend(ordered[start:end])

    return selected


@router.get("/explore-feed", response_model=list[PulseCardSchema])
async def Getexplorefeed(
    background_tasks: BackgroundTasks,
    country: str | None = Query(default=None, max_length=2),
    category: str | None = Query(default=None, max_length=20, description="all | near_you | newsletters | social_media"),
    page: int = Query(default=1, ge=1),
    session: AsyncSession = Depends(_session_dep)
) -> list[PulseCardSchema]:
    from app.config import settings

    subjects = [x for x in settings.Discover_subjects]
    # ONE select + (only if some are missing) ONE batch insert/commit for all
    # subjects, instead of 2-4 sequential database round-trips per subject.
    try:
        topics_db = await topic_repo.get_or_create_many(session, subjects)
    except Exception:
        topics_db = []
    if not topics_db:
        return []

    topic_map = {t.id: t.query for t in topics_db}
    topic_ids = list(topic_map.keys())

    # Pull enough cards per topic so category filtering & multi-page load-more
    # both have deep pools without issuing extra queries.
    fetch_limit_per_topic = min(120, max(32, page * 32))
    cards_db = await card_repo.Listcardsformultipletopics(
        session,
        topic_ids,
        limit_per_topic=fetch_limit_per_topic,
    )

    # A subject with no cards at all is "cold" (same rule as the old per-subject
    # count == 0 check, derived from the query above instead of N more queries).
    topics_with_cards = {c.topic_id for c in cards_db}
    cold_start_subjects = [t.query for t in topics_db if t.id not in topics_with_cards]
    if page == 1:
        for sub in cold_start_subjects:
            background_tasks.add_task(Backgroundrefresh, sub)

    # Cold-start instant paint from the R2 cache on page 1.
    preview_results: list[PulseCardSchema] = []
    if page == 1 and cold_start_subjects:
        sem = asyncio.Semaphore(max(1, settings.explore_preview_concurrency))

        async def _preview(sub: str):
            async with sem:
                try:
                    return await aggregation.build_cache_preview_cards(sub, max_cards=16)
                except Exception:
                    return []

        ptasks = [asyncio.create_task(_preview(sub)) for sub in cold_start_subjects]
        pdone, ppending = await asyncio.wait(ptasks, timeout=settings.explore_preview_budget_seconds)
        for t in ppending:
            t.cancel()
        for t in ptasks:
            if t not in pdone or t.cancelled() or t.exception() is not None:
                continue
            for p in t.result():
                preview_results.append(
                    PulseCardSchema(
                        id=f"preview:{p.source}:{p.source_url}",
                        topic=p.topic,
                        quote=p.quote,
                        headline=p.headline,
                        brief=p.brief,
                        source=p.source,
                        sentiment="neutral",
                        theme=None,
                        language=p.language,
                        source_url=p.source_url,
                        engagement_count=p.engagement_count,
                        published_at=p.published_at,
                        display_label=p.display_label,
                        created_at=p.published_at or datetime.utcnow(),
                        is_preview=True,
                    )
                )

    results = [
        PulseCardSchema(
            id=c.id,
            topic=topic_map.get(c.topic_id, "General"),
            quote=c.quote,
            source=c.source,
            sentiment=c.sentiment,
            theme=c.theme,
            language=c.language,
            source_url=c.source_url,
            engagement_count=c.engagement_count,
            published_at=c.published_at,
            display_label=c.display_label,
            created_at=c.created_at,
        )
        for c in cards_db
    ]
    await _with_headlines(session, cards_db, results)
    results.extend(preview_results)
    results = filter_visible_cards(results, country)
    results = annotate_and_filter(results, country, category)
    results = _balance_explore_cards_per_topic(results, normalize_tab(category), page=page)
    # Mix AFTER the tab filter and per-topic balance so every tab is varied.
    return mix_feed(results)


@router.post("/bulk-cards", response_model=list[PulseCardSchema])
async def Getbulkcards(
    req: Bulkcardsrequest,
    country: str | None = Query(default=None, max_length=2),
    category: str | None = Query(default=None, max_length=20),
    session: AsyncSession = Depends(_session_dep),
) -> list[PulseCardSchema]:
    if not req.topic_ids:
        return []

    topics_db = await topic_repo.get_by_ids(session, list(req.topic_ids))  # one query, not one per id

    topic_map = {t.id: t.query for t in topics_db}
    limit = min(30, max(1, req.limit_per_topic))
    offset = (max(1, req.page) - 1) * limit
    cards_db = await card_repo.Listcardsformultipletopics(
        session,
        req.topic_ids,
        limit_per_topic=limit,
        offset_per_topic=offset,
    )

    cards = [
        PulseCardSchema(
            id=c.id,
            topic=topic_map.get(c.topic_id, "General"),
            quote=c.quote,
            source=c.source,
            sentiment=c.sentiment,
            theme=c.theme,
            language=c.language,
            source_url=c.source_url,
            engagement_count=c.engagement_count,
            published_at=c.published_at,
            display_label=c.display_label,
            created_at=c.created_at,
        )
        for c in cards_db
    ]
    await _with_headlines(session, cards_db, cards)
    return annotate_and_filter(filter_visible_cards(cards, country), country, category)


@router.get("/{topic_id}/cards", response_model=list[PulseCardSchema])
async def get_cards(
    topic_id: str,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    country: str | None = Query(default=None, max_length=2),
    category: str | None = Query(default=None, max_length=20),
    session: AsyncSession = Depends(_session_dep),
) -> list[PulseCardSchema]:
    topic = await topic_repo.get_by_id(session, topic_id)
    if not topic:
        raise HTTPException(status_code=404, detail="Topic not found")

    cards_db = await card_repo.list_for_topic(session, topic_id, page=page, page_size=page_size)
    cards = [
        PulseCardSchema(
            id=c.id,
            topic=topic.query,
            quote=c.quote,
            source=c.source,
            sentiment=c.sentiment,  # type: ignore[arg-type]
            theme=c.theme,
            language=c.language,
            source_url=c.source_url,
            engagement_count=c.engagement_count,
            published_at=c.published_at,
            display_label=c.display_label,
            created_at=c.created_at,
        )
        for c in cards_db
    ]
    await _with_headlines(session, cards_db, cards)
    return annotate_and_filter(filter_visible_cards(cards, country), country, category)


@router.get("/trending", response_model=list[TopicSchema])
async def trending(session: AsyncSession = Depends(_session_dep)) -> list[TopicSchema]:
    topics = await topic_repo.list_trending(session, limit=25)
    return [_topic_schema(t) for t in topics]


@router.get("/{topic_id}", response_model=TopicSchema)
async def get_topic(topic_id: str, session: AsyncSession = Depends(_session_dep)) -> TopicSchema:
    topic = await topic_repo.get_by_id(session, topic_id)
    if not topic:
        raise HTTPException(status_code=404, detail="Topic not found")
    return _topic_schema(topic)


@router.post("/{topic_id}/refresh")
async def refresh(topic_id: str, session: AsyncSession = Depends(_session_dep)) -> dict:
    topic = await topic_repo.get_by_id(session, topic_id)
    if not topic:
        raise HTTPException(status_code=404, detail="Topic not found")

    try:
        await aggregation.refresh_topic(session, topic.query)
    except RefreshBusy:
        raise HTTPException(
            status_code=503,
            detail="The server is busy refreshing other topics; please retry in a few seconds.",
            headers={"Retry-After": "10"},
        )
    return {"status": "ok", "topic_id": topic_id, "refreshed": True}


@router.get("/cards/{card_id}", response_model=PulseCardSchema)
async def get_single_card(
    card_id: str,
    session: AsyncSession = Depends(_session_dep),
) -> PulseCardSchema:
    card = await card_repo.get_by_id(session, card_id)
    if not card:
        raise HTTPException(status_code=404, detail="Card not found")

    topic = await topic_repo.get_by_id(session, card.topic_id)
    topic_query = topic.query if topic else "General"

    single = PulseCardSchema(
        id=card.id,
        topic=topic_query,
        quote=card.quote,
        source=card.source,
        sentiment=card.sentiment,  # type: ignore[arg-type]
        theme=card.theme,
        language=card.language,
        source_url=card.source_url,
        engagement_count=card.engagement_count,
        published_at=card.published_at,
        display_label=card.display_label,
        created_at=card.created_at,
    )
    await _with_headlines(session, [card], [single])
    return annotate_and_filter([single], None)[0]


