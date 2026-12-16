"""Portuguese news headline sentiment analysis (BERT production + Lexicon demo backend).

Production optimizations over legacy implementation:
- Calls ``model.eval()`` so Dropout(0.3) is disabled during inference (fixes non-deterministic outputs).
- Uses ``torch.inference_mode()`` and mini-batch inference (default batch_size=32) instead of
  row-by-row ``df.iterrows()`` execution (~5-15x faster on CPU).
- Clamps dynamic ``max_length`` to BERT's 512-token architectural ceiling.
- Tokenizes each batch once instead of tokenizing every headline twice.
"""

from __future__ import annotations

import logging
import re
import unicodedata
from pathlib import Path
from typing import Protocol, Sequence

from editorial_pipeline.config import EnrichmentConfig

logger = logging.getLogger(__name__)

CLASS_NAMES = ("negative", "positive")


def strip_accents(text: str) -> str:
    """Accent removal using stdlib unicodedata (mirrors unidecode for Portuguese)."""
    normalized = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in normalized if not unicodedata.combining(ch))


def clean_headline_text(text: str | None) -> str:
    """Lowercase, strip accents, and remove @handles from editorial headlines."""
    if not text:
        return ""
    cleaned = strip_accents(str(text).lower())
    tokens = [word for word in cleaned.split() if not word.startswith("@")]
    return " ".join(tokens).strip()


class SentimentClassifier(Protocol):
    def predict_batch(self, headlines: Sequence[str]) -> list[str]: ...


class LexiconSentimentClassifier:
    """Lightweight deterministic PT-BR journalistic headline sentiment classifier.

    Used in local/demo mode and CI so the full pipeline executes in milliseconds
    without downloading a 450MB PyTorch/BERT checkpoint.
    """

    NEGATIVE_TERMS: frozenset[str] = frozenset(
        {
            "acidente", "alerta", "alta", "ameaca", "apreensao", "atraso", "aumento", "bloqueio",
            "buraco", "queda", "cancelamento", "caos", "chuva", "colapso", "conflito", "corte", "crise",
            "crime", "deficit", "demissao", "denuncia", "derrota", "desabamento", "desemprego",
            "desigualdade", "deslizamento", "divida", "doenca", "emergencia", "enchente", "epidemia",
            "escandalo", "estelionato", "falencia", "falha", "falta", "ferido", "feridos",
            "fila", "filas", "fraude", "frustra", "fuga", "furto", "golpe", "greve", "homicidio",
            "impasse", "imposto", "incendio", "inflacao", "inseguranca", "interdicao", "investigacao",
            "lesao", "luto", "morte", "mortes", "multa", "operacao", "paralisacao", "perda",
            "poluicao", "prejuizo", "preocupa", "preso", "pressao", "prisao", "protesto", "punicao",
            "racionamento", "recessao", "recuo", "risco", "roubo", "seca", "sequestro", "suspensao",
            "tempestade", "tensao", "tragedia", "transito", "vandalismo", "violencia",
        }
    )

    POSITIVE_TERMS: frozenset[str] = frozenset(
        {
            "acordo", "ampliacao", "aprovacao", "aprovado", "avanco", "beneficio", "bolsa",
            "campeao", "celebracao", "ciencia", "classificacao", "conquista", "crescimento",
            "cultura", "desconto", "destaque", "economia", "educacao", "emprego", "empregos",
            "energia", "estreia", "expansao", "feira", "festival", "financiamento",
            "fortalecimento", "ganho", "gratuito", "homenagem", "inauguracao", "incentivo",
            "inclusao", "inovacao", "investimento", "isencao", "lancamento", "lideranca",
            "melhoria", "modernizacao", "musica", "obra", "obras", "oportunidade", "ouro",
            "parceria", "pesquisa", "premio", "premiacao", "producao", "programa",
            "progresso", "reabertura", "recorde", "recuperacao", "reducao", "reforma",
            "renovavel", "safra", "saude", "show", "solucao", "sucesso", "sustentavel",
            "tecnologia", "titulo", "turismo", "vaga", "vagas", "vacina", "vitoria",
        }
    )

    # Context bigrams that flip polarity (e.g. "reducao da inflacao" is positive)
    POSITIVE_PHRASES: tuple[str, ...] = (
        "reducao da inflacao",
        "queda no desemprego",
        "queda da inflacao",
        "geracao de empregos",
        "novo recorde",
        "alta nas exportacoes",
        "alta no pib",
        "controle da dengue",
    )

    NEGATIVE_PHRASES: tuple[str, ...] = (
        "queda nas vendas",
        "alta nos precos",
        "alta da inflacao",
        "alta no combustivel",
        "corte de verbas",
        "falta de agua",
        "falta de energia",
        "alerta de tempestade",
    )

    _WORD_RE = re.compile(r"[a-z]+")

    def predict_one(self, headline: str) -> str:
        cleaned = clean_headline_text(headline)
        if not cleaned:
            return "positive"

        score = 0.0
        for phrase in self.POSITIVE_PHRASES:
            if phrase in cleaned:
                score += 2.5
        for phrase in self.NEGATIVE_PHRASES:
            if phrase in cleaned:
                score -= 2.5

        for token in self._WORD_RE.findall(cleaned):
            if token in self.POSITIVE_TERMS:
                score += 1.0
            if token in self.NEGATIVE_TERMS:
                score -= 1.15

        return "negative" if score < 0 else "positive"

    def predict_batch(self, headlines: Sequence[str]) -> list[str]:
        return [self.predict_one(h) for h in headlines]


class BertSentimentClassifier:
    """Fine-tuned BERTimbau (neuralmind/bert-base-portuguese-cased) batched classifier."""

    def __init__(
        self,
        model_name: str,
        weights_path: str | Path,
        batch_size: int = 32,
    ) -> None:
        import torch
        import torch.nn as nn
        from transformers import BertModel, BertTokenizer

        self.torch = torch
        self.batch_size = max(1, batch_size)
        self.tokenizer = BertTokenizer.from_pretrained(model_name)

        class _SentimentHead(nn.Module):
            def __init__(self, n_classes: int) -> None:
                super().__init__()
                self.bert = BertModel.from_pretrained(model_name, return_dict=False)
                self.drop = nn.Dropout(p=0.3)
                self.out = nn.Linear(self.bert.config.hidden_size, n_classes)

            def forward(self, input_ids: object, attention_mask: object) -> object:
                _, pooled = self.bert(input_ids=input_ids, attention_mask=attention_mask)
                return self.out(self.drop(pooled))

        self.device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
        self.model = _SentimentHead(len(CLASS_NAMES))
        state_dict = torch.load(str(weights_path), map_location="cpu", weights_only=True)
        self.model.load_state_dict(state_dict, strict=False)
        self.model.to(self.device)
        # Critical fix: disable dropout during inference for deterministic predictions
        self.model.eval()
        logger.info("Loaded BERT sentiment model (%s) on %s.", model_name, self.device)

    def predict_batch(self, headlines: Sequence[str]) -> list[str]:
        if not headlines:
            return []
        cleaned = [clean_headline_text(h) for h in headlines]
        predictions: list[str] = []

        with self.torch.inference_mode():
            for start in range(0, len(cleaned), self.batch_size):
                batch_texts = cleaned[start : start + self.batch_size]
                encoded = self.tokenizer(
                    batch_texts,
                    padding=True,
                    truncation=True,
                    max_length=512,
                    return_token_type_ids=False,
                    return_attention_mask=True,
                    return_tensors="pt",
                )
                input_ids = encoded["input_ids"].to(self.device)
                attention_mask = encoded["attention_mask"].to(self.device)
                logits = self.model(input_ids, attention_mask)
                pred_indices = self.torch.argmax(logits, dim=1).tolist()
                predictions.extend(CLASS_NAMES[idx] for idx in pred_indices)

        return predictions


def build_sentiment_classifier(config: EnrichmentConfig) -> SentimentClassifier:
    """Instantiate configured sentiment backend with graceful fallback to lexicon."""
    if config.sentiment_backend == "bert":
        weights = Path(config.bert_weights_path) if config.bert_weights_path else None
        if weights and weights.is_file():
            return BertSentimentClassifier(
                model_name=config.bert_model_name,
                weights_path=weights,
                batch_size=config.bert_batch_size,
            )
        logger.warning(
            "SENTIMENT_BACKEND=bert requested but MODEL_PATH '%s' not found; "
            "falling back to LexiconSentimentClassifier.",
            config.bert_weights_path,
        )
    return LexiconSentimentClassifier()
