"""Editorial NLP & Author Entity Resolution enrichment modules."""

from editorial_pipeline.enrichment.authors import AuthorMatcher, enrich_article_authors, normalize_name
from editorial_pipeline.enrichment.sentiment import (
    BertSentimentClassifier,
    LexiconSentimentClassifier,
    build_sentiment_classifier,
    clean_headline_text,
)

__all__ = [
    "AuthorMatcher",
    "BertSentimentClassifier",
    "LexiconSentimentClassifier",
    "build_sentiment_classifier",
    "clean_headline_text",
    "enrich_article_authors",
    "normalize_name",
]
