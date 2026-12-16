"""Author entity resolution: multi-author extraction, alias normalization, and HR fuzzy matching.

Key optimizations over legacy CMS ETL:
1. Pre-indexes the HR staff roster ONCE in ``AuthorMatcher.__init__`` (eliminating repeated
   O(N * M) normalization and tokenization on every article row) + exact O(1) hash lookup.
2. Uses ``rapidfuzz`` when installed and seamlessly falls back to stdlib ``difflib`` in
   zero-dependency demo mode.
3. Deduplicates messy bylines before calling the optional OpenAI LLM extractor, cutting API
   costs dramatically and fixing the retry exception type + lazy client initialization.
4. Includes a deterministic rule-based multi-author parser so demo/offline runs handle
   glued names, emails, parentheticals, and collaboration credits cleanly.
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from dataclasses import dataclass
from difflib import SequenceMatcher
from functools import lru_cache
from typing import Any, Mapping, Sequence

from editorial_pipeline.config import (
    AUTHOR_ALIASES,
    EXTERNAL_WIRE_ENTITIES,
    EnrichmentConfig,
    INTERNAL_BRAND_ENTITIES,
)
from editorial_pipeline.enrichment.sentiment import strip_accents

logger = logging.getLogger(__name__)

CONNECTORS: frozenset[str] = frozenset({"da", "de", "do", "das", "dos", "e"})

try:
    from rapidfuzz import fuzz as _rfuzz

    def _ratio(a: str, b: str) -> float:
        return float(_rfuzz.ratio(a, b))

    def _token_sort_ratio(a: str, b: str) -> float:
        return float(_rfuzz.token_sort_ratio(a, b))

    def _token_set_ratio(a: str, b: str) -> float:
        return float(_rfuzz.token_set_ratio(a, b))

except ImportError:  # pragma: no cover - stdlib fallback

    def _ratio(a: str, b: str) -> float:
        return SequenceMatcher(None, a, b).ratio() * 100.0

    def _token_sort_ratio(a: str, b: str) -> float:
        sa = " ".join(sorted(a.split()))
        sb = " ".join(sorted(b.split()))
        return SequenceMatcher(None, sa, sb).ratio() * 100.0

    def _token_set_ratio(a: str, b: str) -> float:
        set_a = set(a.split())
        set_b = set(b.split())
        inter = " ".join(sorted(set_a & set_b))
        diff_a = " ".join(sorted(set_a - set_b))
        diff_b = " ".join(sorted(set_b - set_a))
        comb_a = f"{inter} {diff_a}".strip()
        comb_b = f"{inter} {diff_b}".strip()
        return max(
            SequenceMatcher(None, inter, comb_a).ratio(),
            SequenceMatcher(None, inter, comb_b).ratio(),
            SequenceMatcher(None, comb_a, comb_b).ratio(),
        ) * 100.0


def normalize_name(name: str | None) -> str:
    """Strip accents, punctuation, and extra whitespace; lowercase result."""
    if not name:
        return ""
    text = strip_accents(str(name))
    text = re.sub(r"[^\w\s]", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text.lower()


def relevant_tokens(normalized_name: str) -> tuple[str, ...]:
    return tuple(tok for tok in normalized_name.split() if tok not in CONNECTORS)


def canonicalize_alias(author: str, aliases: Mapping[str, str] = AUTHOR_ALIASES) -> str:
    norm = normalize_name(author)
    return aliases.get(norm, norm)


@dataclass(frozen=True)
class StaffCandidate:
    original: str
    normalized: str
    tokens: tuple[str, ...]
    token_set: frozenset[str]


@dataclass(frozen=True)
class MatchResult:
    matched_hr_name: str
    is_staff_match: int
    similarity_score: float


class AuthorMatcher:
    """Pre-indexed HR roster matcher with O(1) exact lookup and fuzzy fallback."""

    def __init__(
        self,
        hr_names: Sequence[str],
        *,
        threshold: float = 88.0,
        margin: float = 6.0,
        first_name_min: float = 85.0,
        known_entities: frozenset[str] | None = None,
    ) -> None:
        self.threshold = threshold
        self.margin = margin
        self.first_name_min = first_name_min
        self.known_entities = (
            known_entities
            if known_entities is not None
            else (INTERNAL_BRAND_ENTITIES | EXTERNAL_WIRE_ENTITIES)
        )

        self._exact_index: dict[str, str] = {}
        self._candidates: list[StaffCandidate] = []
        seen_norm: set[str] = set()

        for raw in hr_names:
            if not raw:
                continue
            original = str(raw).strip()
            norm = normalize_name(original)
            if not norm or norm in seen_norm:
                continue
            tokens = relevant_tokens(norm)
            if not tokens:
                continue
            seen_norm.add(norm)
            self._exact_index[norm] = original
            self._candidates.append(
                StaffCandidate(
                    original=original,
                    normalized=norm,
                    tokens=tokens,
                    token_set=frozenset(tokens),
                )
            )

        self._cached_match = lru_cache(maxsize=4096)(self._match_uncached)

    def match(self, author_name: str) -> MatchResult:
        return self._cached_match(normalize_name(author_name))

    def _match_uncached(self, norm: str) -> MatchResult:
        if not norm:
            return MatchResult("-", 0, 0.0)

        # Known brand or external wire entities are never matched against payroll employees
        if norm in self.known_entities:
            return MatchResult(norm, 0, 100.0)

        if not self._candidates:
            return MatchResult("-", 0, 0.0)

        # 1) O(1) exact normalized match
        exact = self._exact_index.get(norm)
        if exact is not None:
            return MatchResult(exact, 1, 100.0)

        tokens_author = relevant_tokens(norm)
        if not tokens_author:
            return MatchResult("-", 0, 0.0)

        # 2) Unambiguous subset match (same first name + all author tokens contained in HR full name)
        if len(tokens_author) >= 2:
            subset_hits = [
                cand
                for cand in self._candidates
                if tokens_author[0] == cand.tokens[0]
                and all(tok in cand.token_set for tok in tokens_author)
            ]
            if len(subset_hits) == 1:
                return MatchResult(subset_hits[0].original, 1, 100.0)

        # 3) Fuzzy matching gated by first-name similarity + minimum score + ambiguity margin
        first_author = tokens_author[0]
        scored: list[tuple[float, str]] = []

        for cand in self._candidates:
            if _ratio(first_author, cand.tokens[0]) < self.first_name_min:
                continue
            score_sort = _token_sort_ratio(norm, cand.normalized)
            score_set = _token_set_ratio(norm, cand.normalized)
            combined = score_sort * 0.60 + score_set * 0.40
            scored.append((combined, cand.original))

        if not scored:
            return MatchResult("-", 0, 0.0)

        scored.sort(key=lambda item: item[0], reverse=True)
        best_score, best_name = scored[0]
        runner_up = scored[1][0] if len(scored) > 1 else 0.0

        if best_score < self.threshold:
            return MatchResult("-", 0, 0.0)

        if len(scored) > 1 and (best_score - runner_up) < self.margin:
            return MatchResult("-", 0, 0.0)

        return MatchResult(best_name, 1, round(best_score, 2))


_NONSTANDARD_RE = re.compile(r"[()?@+]| e | E | com |[,/\\\-]|\d")
_EMAIL_RE = re.compile(r"\S+@\S+\.\S+")
_COLLAB_PREFIX_RE = re.compile(
    r"\b(?:com\s+informa[çc][õo]es\s+d[aeo]s?|colaborar(?:am|ou)|especial\s+para\s+o|por)\b",
    flags=re.IGNORECASE,
)
_CAMEL_SPLIT_RE = re.compile(r"([a-zà-öø-ÿ])([A-ZÀ-ÖØ-Þ])")


_KNOWN_SINGLE_WORD_BRANDS: frozenset[str] = frozenset(
    tok for ent in (INTERNAL_BRAND_ENTITIES | EXTERNAL_WIRE_ENTITIES) for tok in ent.split()
)


def _has_glued_names(text: str) -> bool:
    for word in text.split():
        clean_word = re.sub(r"[^\w]", "", word).lower()
        if clean_word in _KNOWN_SINGLE_WORD_BRANDS:
            continue
        if _CAMEL_SPLIT_RE.search(word):
            return True
    return False


def is_nonstandard_byline(raw_author: str) -> bool:
    """Detect compound, noisy, or malformed bylines requiring extraction/splitting."""
    if not raw_author:
        return False
    return bool(_NONSTANDARD_RE.search(raw_author)) or _has_glued_names(raw_author)


def _split_camel_token(match: re.Match[str]) -> str:
    word = match.group(0)
    if word.lower() in _KNOWN_SINGLE_WORD_BRANDS:
        return word
    return _CAMEL_SPLIT_RE.sub(r"\1, \2", word)


def split_authors_rule_based(raw_author: str) -> list[str]:
    """Deterministic multi-author extractor handling glued names, emails, and credits."""
    text = str(raw_author).strip()
    if not text:
        return []

    # Separate glued names like "Camila AlencarRafael Nogueira" while preserving brand tokens like "WirePress"
    text = re.sub(r"\b[A-Za-zÀ-ÖØ-öø-ÿ]+\b", _split_camel_token, text)
    # Remove inline email addresses (e.g., "(camila.alencar@diariohorizonte.com.br)")
    text = _EMAIL_RE.sub("", text)
    # Strip collaboration boilerplate while keeping the entity/person names
    text = _COLLAB_PREFIX_RE.sub(",", text)
    # Replace structural separators with commas
    text = re.sub(r"[();/\\|+]+", ",", text)
    text = re.sub(r"\s+(?:e|E|com)\s+", ", ", text)

    parts: list[str] = []
    for piece in text.split(","):
        cleaned = re.sub(r"\s+", " ", piece).strip(" -–—.")
        if cleaned and len(cleaned) >= 2:
            parts.append(cleaned)
    return parts or [raw_author.strip()]


class LLMAuthorExtractor:
    """Optional OpenAI-backed byline splitter with deduplication cache and rule fallback."""

    def __init__(self, config: EnrichmentConfig) -> None:
        self.api_key = config.openai_api_key.strip()
        self.model = config.openai_model
        self._client: Any = None
        self._cache: dict[str, list[str]] = {}

    @property
    def enabled(self) -> bool:
        return bool(self.api_key)

    def _get_client(self) -> Any:
        if self._client is None:
            from openai import OpenAI

            self._client = OpenAI(api_key=self.api_key)
        return self._client

    def extract(self, raw_byline: str) -> list[str]:
        if raw_byline in self._cache:
            return self._cache[raw_byline]

        if not self.enabled:
            result = split_authors_rule_based(raw_byline)
            self._cache[raw_byline] = result
            return result

        prompt = (
            "Extraia todos os nomes de pessoas ou veículos/entidades jornalísticas presentes "
            "na assinatura editorial abaixo. Remova e-mails, cargos e textos auxiliares "
            "como 'com informações de' ou 'colaborou'. Responda APENAS com os nomes "
            "separados por vírgula, ou 'NENHUMA' se não houver nomes.\n\n"
            f"Assinatura: '{raw_byline}'"
        )
        try:
            client = self._get_client()
            response = client.chat.completions.create(
                model=self.model,
                messages=[{"role": "user", "content": prompt}],
                max_tokens=256,
                temperature=0,
            )
            content = (response.choices[0].message.content or "").strip()
            if not content or content.upper() == "NENHUMA":
                result = split_authors_rule_based(raw_byline)
            else:
                result = [p.strip() for p in content.split(",") if p.strip()]
        except Exception as exc:
            logger.warning(
                "LLM author extraction failed for '%s' (%s); falling back to rule-based parser.",
                raw_byline,
                exc,
            )
            result = split_authors_rule_based(raw_byline)

        self._cache[raw_byline] = result
        return result


def enrich_article_authors(
    articles: Sequence[Mapping[str, Any]],
    hr_names: Sequence[str],
    config: EnrichmentConfig,
    *,
    internal_brands: frozenset[str] = INTERNAL_BRAND_ENTITIES,
) -> list[dict[str, Any]]:
    """Explode compound bylines, validate against HR roster, and compute internal attribution.

    Attribution rules:
    - Excludes ``Infomercial``, ``Desconhecido``, and empty authors.
    - Each author row gets ``is_staff_match``, ``similarity_score``, ``matched_hr_name``.
    - ``is_internal_content = 1`` if the author is an internal staff member, an internal brand
      entity, OR if the article has at least one internal co-author (co-authorship propagation).
    - ``author_count`` records the number of distinct resolved authors per article ``id``.
    """
    matcher = AuthorMatcher(
        hr_names,
        threshold=config.fuzzy_threshold,
        margin=config.fuzzy_margin,
        first_name_min=config.fuzzy_first_name_min,
    )
    extractor = LLMAuthorExtractor(config)

    exploded: list[dict[str, Any]] = []
    seen_pk: set[tuple[str, str]] = set()

    for article in articles:
        raw_author = str(article.get("author") or "").strip()
        if not raw_author or raw_author.lower() in {"infomercial", "desconhecido", "nulo"}:
            continue

        if is_nonstandard_byline(raw_author):
            split_names = extractor.extract(raw_author)
        else:
            split_names = [raw_author]

        article_id = str(article["id"]).strip()

        for candidate_name in split_names:
            canonical = canonicalize_alias(candidate_name)
            if not canonical:
                continue

            # Case-insensitive PK deduplication matching SQL Server collation
            pk = (article_id.lower(), canonical.lower())
            if pk in seen_pk:
                continue
            seen_pk.add(pk)

            match = matcher.match(canonical)
            is_internal_row = 1 if (match.is_staff_match == 1 or canonical in internal_brands) else 0

            row = dict(article)
            row["id"] = article_id
            row["author"] = canonical
            row["is_staff_match"] = match.is_staff_match
            row["similarity_score"] = match.similarity_score
            row["matched_hr_name"] = match.matched_hr_name
            row["is_internal_content"] = is_internal_row
            exploded.append(row)

    # Co-authorship propagation: if ANY author on an article is internal, mark all its rows internal
    internal_article_ids = {
        row["id"] for row in exploded if row["is_internal_content"] == 1
    }
    author_counts = Counter(row["id"] for row in exploded)

    for row in exploded:
        if row["id"] in internal_article_ids:
            row["is_internal_content"] = 1
        row["author_count"] = author_counts[row["id"]]

    return exploded
