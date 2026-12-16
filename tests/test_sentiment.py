"""Unit tests for headline preprocessing and sentiment classification."""

from __future__ import annotations

import unittest

from editorial_pipeline.enrichment.sentiment import LexiconSentimentClassifier, clean_headline_text


class TestSentimentClassifier(unittest.TestCase):
    def setUp(self) -> None:
        self.clf = LexiconSentimentClassifier()

    def test_clean_headline_removes_accents_and_mentions(self) -> None:
        cleaned = clean_headline_text("Atenção @redacao: Inauguração do Parque!")
        self.assertEqual(cleaned, "atencao inauguracao do parque!")

    def test_polarity_classification(self) -> None:
        pos = self.clf.predict_one("Exportações batem recorde e ampliam geração de empregos")
        neg = self.clf.predict_one("Chuva forte provoca bloqueio, filas e alerta de tempestade")
        self.assertEqual(pos, "positive")
        self.assertEqual(neg, "negative")

    def test_phrase_context_override(self) -> None:
        # "inflacao" alone is negative, but "reducao da inflacao" flips to positive
        self.assertEqual(self.clf.predict_one("Redução da inflação estimula investimentos"), "positive")
        self.assertEqual(self.clf.predict_one("Alta nos preços preocupa consumidores"), "negative")


if __name__ == "__main__":
    unittest.main()
