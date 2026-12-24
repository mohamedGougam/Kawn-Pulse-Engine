from __future__ import annotations

from dataclasses import dataclass

from app.config import settings
from app.utils.lang_utils import detect_language


@dataclass
class SentimentResult:
    label: str  # positive/neutral/negative
    score: float


class SentimentService:
    def __init__(self) -> None:
        self._pipeline = None
        self._ready = False

    def _ensure_pipeline(self) -> None:
        if self._ready:
            return
        self._ready = True
        try:
            import torch  # noqa
            from transformers import pipeline  # type: ignore

            self._pipeline = pipeline("sentiment-analysis", model=settings.ai_sentiment_model)
        except Exception:
            self._pipeline = None

    def analyze(self, texts: list[str]) -> list[SentimentResult]:
        self._ensure_pipeline()
        if not texts:
            return []

        if self._pipeline is None:
            return [lexicon_sentiment(t) for t in texts]

        try:
            out = self._pipeline(texts, truncation=True)
            results: list[SentimentResult] = []
            for r in out:
                label = str(r.get("label", "neutral")).lower()
                score = float(r.get("score", 0.0))

                # CardiffNLP label mapping varies; normalize:
                if "pos" in label:
                    norm = "positive"
                elif "neg" in label:
                    norm = "negative"
                else:
                    norm = "neutral"

                results.append(SentimentResult(label=norm, score=score))
            return results
        except Exception:
            return [lexicon_sentiment(t) for t in texts]


_vader = None


def _get_vader():
    global _vader
    if _vader is None:
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

        _vader = SentimentIntensityAnalyzer()
    return _vader


_FR_POS = {
    "succès", "réussite", "progrès", "record", "victoire", "croissance", "innovation",
    "positif", "excellent", "nouveau", "lancement", "accord", "paix", "amélioration",
    "hausse", "opportunité", "partenariat", "soutien", "bravo", "bien",
}
_FR_NEG = {
    "crise", "échec", "chute", "guerre", "conflit", "accident", "mort", "victime",
    "attaque", "négatif", "grave", "risque", "baisse", "scandale", "menace", "protestation",
    "grève", "tension", "sanction", "fermeture", "déficit", "catastrophe",
}
_AR_POS = {
    "نجاح", "تقدم", "فوز", "نمو", "ابتكار", "إيجابي", "ممتاز", "جديد", "إطلاق",
    "اتفاق", "سلام", "تحسن", "ارتفاع", "شراكة", "دعم", "تطوير", "إنجاز", "تعاون",
}
_AR_NEG = {
    "أزمة", "فشل", "حرب", "صراع", "حادث", "وفاة", "ضحايا", "هجوم", "سلبي",
    "خطير", "تراجع", "انخفاض", "فضيحة", "تهديد", "احتجاج", "عقوبات", "إغلاق", "كارثة",
}


def _simple_lexicon_score(text: str, pos_words: set[str], neg_words: set[str]) -> float:
    import re
    tokens = re.findall(r"[\w\u0600-\u06FF]+", text.lower())
    if not tokens:
        return 0.0
    pos = sum(1 for tok in tokens if tok in pos_words)
    neg = sum(1 for tok in tokens if tok in neg_words)
    if pos == 0 and neg == 0:
        return 0.0
    return max(-1.0, min(1.0, (pos - neg) / max(1, pos + neg)))


def lexicon_sentiment(text: str) -> SentimentResult:
    """Multilingual pure-Python sentiment scorer (English via VADER + Arabic/French lexicons)."""
    text = (text or "").strip()
    if not text:
        return SentimentResult(label="neutral", score=0.5)
    lang = detect_language(text)
    band = settings.sentiment_neutral_band

    if lang == "ar":
        compound = _simple_lexicon_score(text, _AR_POS, _AR_NEG)
    elif lang == "fr":
        compound = _simple_lexicon_score(text, _FR_POS, _FR_NEG)
    elif lang in ("en", "und"):
        try:
            compound = float(_get_vader().polarity_scores(text)["compound"])
        except Exception:
            compound = 0.0
    else:
        return SentimentResult(label="neutral", score=0.5)

    if compound >= band:
        return SentimentResult(label="positive", score=round(abs(compound), 3))
    if compound <= -band:
        return SentimentResult(label="negative", score=round(abs(compound), 3))
    return SentimentResult(label="neutral", score=round(1.0 - abs(compound), 3))
