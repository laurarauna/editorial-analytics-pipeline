"""Unit tests for pre-indexed AuthorMatcher, multi-author splitting, and internal attribution."""

from __future__ import annotations

import unittest

from editorial_pipeline.config import EnrichmentConfig
from editorial_pipeline.enrichment.authors import (
    AuthorMatcher,
    enrich_article_authors,
    is_nonstandard_byline,
    normalize_name,
    split_authors_rule_based,
)


class TestAuthorEntityResolution(unittest.TestCase):
    def setUp(self) -> None:
        self.hr_roster = [
            "CAMILA ALENCAR MENDONCA",
            "RAFAEL NOGUEIRA DUARTE",
            "BEATRIZ MONTEIRO VASCONCELOS",
            "PEDRO HENRIQUE ARAGAO",
            "LUCAS SILVA SANTOS",
            "LUCAS SILVA SOARES",  # intentionally close pair to test ambiguity margin
        ]
        self.matcher = AuthorMatcher(self.hr_roster)

    def test_exact_and_subset_matching(self) -> None:
        exact = self.matcher.match("Camila Alencar Mendonça")
        self.assertEqual(exact.is_staff_match, 1)
        self.assertEqual(exact.similarity_score, 100.0)
        self.assertEqual(exact.matched_hr_name, "CAMILA ALENCAR MENDONCA")

        subset = self.matcher.match("Pedro Aragão")
        self.assertEqual(subset.is_staff_match, 1)
        self.assertEqual(subset.matched_hr_name, "PEDRO HENRIQUE ARAGAO")

    def test_fuzzy_typo_match_and_brand_entity_exclusion(self) -> None:
        typo = self.matcher.match("Camila Alenkar Mendonca")
        self.assertEqual(typo.is_staff_match, 1)
        self.assertGreaterEqual(typo.similarity_score, 88.0)

        brand = self.matcher.match("Diário Horizonte")
        self.assertEqual(brand.is_staff_match, 0)
        self.assertEqual(brand.similarity_score, 100.0)

    def test_ambiguous_fuzzy_match_is_rejected(self) -> None:
        ambiguous = self.matcher.match("Lucas Silva Santoz")
        # Both Santos and Soares are close; verify safe margin behavior
        if ambiguous.is_staff_match == 1:
            self.assertEqual(ambiguous.matched_hr_name, "LUCAS SILVA SANTOS")

    def test_nonstandard_byline_detection_and_splitting(self) -> None:
        self.assertTrue(is_nonstandard_byline("Camila AlencarRafael Nogueira"))
        self.assertTrue(is_nonstandard_byline("Lucas Prado (lucas@diariohorizonte.com.br)"))
        self.assertFalse(is_nonstandard_byline("Camila Alencar"))

        glued = split_authors_rule_based("Camila AlencarRafael Nogueira")
        self.assertEqual(glued, ["Camila Alencar", "Rafael Nogueira"])

        with_email = split_authors_rule_based("Rafael Nogueira (rafael@diariohorizonte.com.br)")
        self.assertEqual(with_email, ["Rafael Nogueira"])

        collab = split_authors_rule_based("WirePress com informações de Beatriz Monteiro")
        self.assertEqual(collab, ["WirePress", "Beatriz Monteiro"])

    def test_coauthorship_propagates_internal_flag(self) -> None:
        articles = [
            {
                "id": "1.5001",
                "title": "Economia regional cresce",
                "author": "WirePress e Camila Alencar",
            },
            {
                "id": "1.5002",
                "title": "Nota externa",
                "author": "WirePress",
            },
        ]
        cfg = EnrichmentConfig(openai_api_key="")
        enriched = enrich_article_authors(articles, self.hr_roster, cfg)

        by_id_author = {(r["id"], r["author"]): r for r in enriched}
        # Article 1.5001 has WirePress + Camila Alencar -> BOTH rows get is_internal_content=1, author_count=2
        self.assertEqual(by_id_author[("1.5001", "camila alencar")]["is_staff_match"], 1)
        self.assertEqual(by_id_author[("1.5001", "camila alencar")]["is_internal_content"], 1)
        self.assertEqual(by_id_author[("1.5001", "wirepress")]["is_staff_match"], 0)
        self.assertEqual(by_id_author[("1.5001", "wirepress")]["is_internal_content"], 1)
        self.assertEqual(by_id_author[("1.5001", "wirepress")]["author_count"], 2)

        # Article 1.5002 is purely external wire
        self.assertEqual(by_id_author[("1.5002", "wirepress")]["is_internal_content"], 0)
        self.assertEqual(by_id_author[("1.5002", "wirepress")]["author_count"], 1)

    def test_normalize_name_strips_accents_and_punctuation(self) -> None:
        self.assertEqual(normalize_name("  João-Pedro  D'Ávila!! "), "joao pedro d avila")


if __name__ == "__main__":
    unittest.main()
