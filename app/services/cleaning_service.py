from __future__ import annotations

from app.services.normalization_service import NormalizedItem
from app.utils.lang_utils import detect_language
from app.utils.text_utils import (
    clean_text,
    content_fingerprint,
    is_low_quality,
    trim_text,
)


class CleaningService:
    def clean(self, items: list[NormalizedItem]) -> list[NormalizedItem]:
        cleaned: list[NormalizedItem] = []
        seen: set[str] = set()

        for it in items:
            raw_text = it.text or ""
            raw_title = it.title or ""

            text = clean_text(raw_text)
            title_clean = clean_text(raw_title)

            if not text or is_low_quality(text):
                if title_clean and not is_low_quality(title_clean, min_len=12, min_words=2):
                    text = title_clean
                else:
                    continue

            if is_low_quality(text, min_len=12, min_words=2):
                continue

            # Keep the article text (not one picked sentence): it is the card brief.
            text = trim_text(text, max_len=600)

            fp = content_fingerprint(it.source, it.source_url, text)
            if fp in seen:
                continue
            seen.add(fp)

            language = it.language
            if not language or language == "und":
                detected = detect_language(text)
                if detected and detected != "und":
                    language = detected

            cleaned.append(
                NormalizedItem(
                    source=it.source,
                    source_url=it.source_url,
                    topic=it.topic,
                    author=it.author,
                    text=text,
                    title=clean_text(it.title or "") or it.title,
                    published_at=it.published_at,
                    engagement_count=it.engagement_count,
                    language=language,
                    external_id=it.external_id,
                )
            )

        return cleaned
