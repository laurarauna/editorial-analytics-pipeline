"""Deterministic synthetic newsroom generator for zero-credential portfolio demos.

Implements both ``GA4DataSource`` and ``CMSAndHRSource`` so all 8 real ETL stages run
end-to-end on realistic fictional data (Horizonte Media Group) without exposing any
proprietary company data, server hostnames, property IDs, or real employee names.
"""

from __future__ import annotations

import calendar
import hashlib
import math
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Sequence

from editorial_pipeline.config import DEFAULT_REGIONAL_PATHS, EVENT_NAME_TO_COLUMN

# 100% fictional HR payroll roster (newsroom staff)
FICTIONAL_HR_ROSTER: tuple[str, ...] = (
    "CAMILA ALENCAR MENDONCA",
    "RAFAEL NOGUEIRA DUARTE",
    "BEATRIZ MONTEIRO VASCONCELOS",
    "LUCAS PRADO TEIXEIRA",
    "DANIELA SIQUEIRA BARROS",
    "THIAGO AZEVEDO CORREA",
    "MARIANA PEIXOTO RIBEIRO",
    "HENRIQUE BASTOS CAVALCANTI",
    "JULIANA FREITAS SAMPAIO",
    "GUSTAVO TAVARES MOREIRA",
    "FERNANDA COELHO NASCIMENTO",
    "BRUNO CAVALCANTE PEREIRA",
    "LARISSA MOURA FONSECA",
    "PEDRO HENRIQUE ARAGAO",
    "ALINE CARDOSO SANTANA",
    "VINICIUS MACHADO QUEIROZ",
    "CAROLINA RESENDE MELO",
    "EDUARDO LINS GUIMARAES",
)

# Realistic messy byline variations to exercise fuzzy matching, aliases, & multi-author splitting
MESSY_BYLINES: tuple[str, ...] = (
    "Camila Alencar",
    "Rafael Nogueira",
    "Bea Monteiro",  # alias -> Beatriz Monteiro
    "Lucas Prado (lucas.prado@diariohorizonte.com.br)",  # email stripping
    "Dani Siqueira",  # alias -> Daniela Siqueira
    "Thiago Azevedo",
    "Mariana Peixoto",
    "Henrique Bastos",
    "Juliana Freitas",
    "Gustavo Tavares",
    "Fernanda Coelho",
    "Bruno Cavalcante",
    "Larissa Moura",
    "Pedro Aragao",  # subset match against PEDRO HENRIQUE ARAGAO
    "Aline Cardoso",
    "Vinicius Machado",
    "Carolina Resende",
    "Eduardo Lins",
    "Camila Alenkar Mendonça",  # typo -> fuzzy match (~95.7% similarity)!
    "Rafael Nogueira e Juliana Freitas",  # co-authorship
    "Camila AlencarMariana Peixoto",  # glued CamelCase names
    "WirePress e Lucas Prado",  # hybrid internal + external wire -> materia_interna=1
    "Agência Nacional com informações de Beatriz Monteiro",  # collab credit
    "Redação Diário Horizonte",  # internal brand entity
    "Rádio Horizonte FM",  # internal brand alias
    "WirePress",  # external wire
    "Agência Nacional",  # external wire
    "Portal Entretenimento",  # external wire
    "Horóscopo Vida",  # external syndication
)

SECTION_CATALOG: dict[str, dict[str, Any]] = {
    "Cidades": {
        "slug": "cidades",
        "weight": 1.35,
        "base_views": 3400,
        "eng_sec": 78,
        "scroll_rate": 0.62,
        "sub_rate": 0.008,
        "headlines_pos": [
            "Novo corredor de transporte reduz tempo de viagem em 30% na região central",
            "Prefeitura inaugura parque linear com ciclovia e energia solar gratuita",
            "Mutirão de saúde amplia atendimento e vacinação em 14 bairros no fim de semana",
            "Reforma do mercado municipal impulsiona turismo e gera 400 novas vagas",
            "Programa de arborização alcança marca recorde de 50 mil mudas plantadas",
        ],
        "headlines_neg": [
            "Chuva forte provoca bloqueio em avenidas e deixa semáforos fora do ar",
            "Moradores denunciam falta de água e atraso em obras de drenagem no setor oeste",
            "Acidente em rodovia metropolitana causa filas de 8 km no horário de pico",
            "Alerta de tempestade prevê rajadas de vento e risco de deslizamento na capital",
            "Interdição de viaduto aumenta transtornos no trânsito nesta segunda-feira",
        ],
    },
    "Economia": {
        "slug": "economia",
        "weight": 1.25,
        "base_views": 3100,
        "eng_sec": 108,
        "scroll_rate": 0.69,
        "sub_rate": 0.019,
        "headlines_pos": [
            "Exportações do agronegócio batem recorde e impulsionam crescimento regional",
            "Redução da inflação abre espaço para novos investimentos e geração de empregos",
            "Linha de financiamento sustentável oferece juros reduzidos para pequenos negócios",
            "Indústria de tecnologia lidera expansão do PIB estadual no trimestre",
            "Isenção tributária estimula modernização de cooperativas e amplia produção",
        ],
        "headlines_neg": [
            "Alta nos preços dos combustíveis pressiona frete e encarece cesta básica",
            "Queda nas vendas do varejo acende alerta entre lojistas antes do fechamento",
            "Corte de verbas e dívida pública ampliam tensão no orçamento do próximo ano",
            "Inflação de serviços acelera e reduz poder de compra das famílias",
            "Atraso em safra eleva prejuízo de produtores e risco de desabastecimento",
        ],
    },
    "Política": {
        "slug": "politica",
        "weight": 1.30,
        "base_views": 3800,
        "eng_sec": 96,
        "scroll_rate": 0.64,
        "sub_rate": 0.022,
        "headlines_pos": [
            "Assembleia aprova acordo de modernização fiscal com foco em transparência digital",
            "Consórcio interestadual firma parceria para obras de infraestrutura e mobilidade",
            "Novo plano plurianual amplia investimento em educação básica e pesquisa pública",
            "Comissão aprova incentivo para energia renovável em prédios públicos",
        ],
        "headlines_neg": [
            "Investigação apura fraude em contratos e provoca crise na base aliada",
            "Votação de aumento de imposto gera protesto e paralisação na Câmara",
            "Denúncia de corte em verbas da saúde acirra conflito entre lideranças",
            "Impasse sobre reforma administrativa adia votação e eleva tensão política",
        ],
    },
    "Esporte": {
        "slug": "esporte",
        "weight": 1.20,
        "base_views": 3600,
        "eng_sec": 74,
        "scroll_rate": 0.58,
        "sub_rate": 0.007,
        "headlines_pos": [
            "Time da casa conquista vitória histórica e assume liderança do campeonato",
            "Atleta local garante ouro no sul-americano e classificação para o mundial",
            "Estádio recebe modernização de gramado e iluminação para estreia da temporada",
            "Projeto esportivo gratuito revela novos talentos em escolinhas comunitárias",
        ],
        "headlines_neg": [
            "Derrota fora de casa agrava crise e coloca treinador sob pressão da torcida",
            "Lesão de artilheiro preocupa comissão técnica antes de decisão no mata-mata",
            "Suspensão de três titulares obriga mudança tática de emergência no clássico",
            "Multa e punição por incidentes na arquibancada geram prejuízo ao clube",
        ],
    },
    "Tecnologia": {
        "slug": "tecnologia",
        "weight": 0.90,
        "base_views": 2400,
        "eng_sec": 115,
        "scroll_rate": 0.72,
        "sub_rate": 0.017,
        "headlines_pos": [
            "Hub de inovação lança programa gratuito de bolsas em inteligência artificial",
            "Startups brasileiras atraem investimento recorde em soluções de energia limpa",
            "Nova plataforma de ciência de dados acelera diagnóstico médico em hospitais",
            "Parceria universitária inaugura laboratório aberto de robótica e automação",
        ],
        "headlines_neg": [
            "Onda de golpes digitais e fraude bancária faz alerta de segurança disparar",
            "Falha em provedor de nuvem provoca queda de sistemas em bancos e comércio",
            "Investigação revela vazamento de dados e risco para milhões de usuários",
        ],
    },
    "Cultura & Magazine": {
        "slug": "cultura",
        "weight": 0.85,
        "base_views": 2200,
        "eng_sec": 98,
        "scroll_rate": 0.67,
        "sub_rate": 0.011,
        "headlines_pos": [
            "Festival de música e gastronomia celebra patrimônio histórico com entrada gratuita",
            "Mostra de cinema independente estreia com recorde de produções nacionais",
            "Reabertura do teatro municipal traz programação especial de homenagem à literatura",
            "Exposição interativa de arte contemporânea ganha prêmio nacional de curadoria",
        ],
        "headlines_neg": [
            "Cancelamento de show internacional frustra fãs e gera filas por reembolso",
            "Corte no fundo de cultura ameaça manutenção de museus e bibliotecas locais",
            "Incêndio atinge acervo histórico e mobiliza força-tarefa de restauração",
        ],
    },
    "Saúde": {
        "slug": "saude",
        "weight": 0.95,
        "base_views": 2700,
        "eng_sec": 102,
        "scroll_rate": 0.70,
        "sub_rate": 0.013,
        "headlines_pos": [
            "Pesquisa nacional comprova avanço em vacina e fortalece controle da dengue",
            "Hospital público inaugura ala de telemedicina com redução recorde nas filas",
            "Programa de prevenção gratuita amplia exames de rotina na rede básica",
        ],
        "headlines_neg": [
            "Aumento de casos respiratórios acende alerta de emergência em prontos-socorros",
            "Falta de medicamentos essenciais preocupa pacientes em unidades de saúde",
            "Seca prolongada eleva risco de doenças e leva hospitais à lotação máxima",
        ],
    },
    "Emprego & Carreira": {
        "slug": "emprego",
        "weight": 0.90,
        "base_views": 2900,
        "eng_sec": 89,
        "scroll_rate": 0.68,
        "sub_rate": 0.014,
        "headlines_pos": [
            "Feira de empregos oferece 3.500 vagas imediatas e cursos gratuitos de tecnologia",
            "Concurso público abre inscrições com salários de até R$ 14 mil e inclusão digital",
            "Setor de logística lidera geração de empregos formais pelo sexto mês seguido",
        ],
        "headlines_neg": [
            "Demissão em massa no setor automotivo eleva desemprego na região industrial",
            "Golpe da falsa vaga de emprego faz vítimas e gera alerta da polícia civil",
        ],
    },
    "Opinião": {
        "slug": "opiniao",
        "weight": 0.65,
        "base_views": 1850,
        "eng_sec": 134,
        "scroll_rate": 0.75,
        "sub_rate": 0.026,
        "headlines_pos": [
            "Por que a transição energética sustentável é a maior oportunidade da década",
            "Educação pública e ciência: o caminho comprovado para o progresso regional",
            "Inovação nas cidades médias redefine o futuro do trabalho e da moradia",
        ],
        "headlines_neg": [
            "O custo invisível da crise fiscal e da falta de planejamento urbano",
            "Insegurança jurídica trava investimentos e aprofunda a desigualdade regional",
            "Quando o corte de verbas na prevenção se transforma em tragédia anunciada",
        ],
    },
    "Clima": {
        "slug": "clima",
        "weight": 0.70,
        "base_views": 2500,
        "eng_sec": 62,
        "scroll_rate": 0.56,
        "sub_rate": 0.005,
        "headlines_pos": [
            "Frente fria traz alívio no calor e melhora umidade do ar no fim de semana",
            "Previsão indica tempo firme e sol ameno para feriado prolongado",
        ],
        "headlines_neg": [
            "Alerta vermelho de tempestade prevê granizo e risco de enchente em 28 cidades",
            "Onda de calor extremo e seca severa mantêm estado em alerta de emergência",
        ],
    },
}

CITIES_POOL: tuple[tuple[str, str, float], ...] = (
    ("Belo Horizonte", "Minas Gerais", 1.00),
    ("São Paulo", "São Paulo", 0.82),
    ("Brasília", "Distrito Federal", 0.68),
    ("Curitiba", "Paraná", 0.64),
    ("Rio de Janeiro", "Rio de Janeiro", 0.52),
    ("Porto Alegre", "Rio Grande do Sul", 0.45),
    ("Campinas", "São Paulo", 0.34),
    ("Uberlândia", "Minas Gerais", 0.31),
    ("Florianópolis", "Santa Catarina", 0.27),
    ("Salvador", "Bahia", 0.25),
    ("Recife", "Pernambuco", 0.22),
    ("Vitória", "Espírito Santo", 0.21),
    ("Ribeirão Preto", "São Paulo", 0.19),
    ("Londrina", "Paraná", 0.17),
    ("Joinville", "Santa Catarina", 0.16),
    ("Cuiabá", "Mato Grosso", 0.14),
    ("Campo Grande", "Mato Grosso do Sul", 0.13),
    ("Fortaleza", "Ceará", 0.12),
)

VIDEO_CATALOG: tuple[dict[str, Any], ...] = (
    {
        "video_id": "90101",
        "host": "videos.diariohorizonte.com.br",
        "slug": "entrevista-exclusiva-plano-mobilidade-urbana-90101",
        "title": "Entrevista exclusiva: como o novo plano de mobilidade muda o transporte | Vídeos | Diário Horizonte",
        "base_plays": 4200,
        "embed_share": 0.68,
    },
    {
        "video_id": "90102",
        "host": "videos.diariohorizonte.com.br",
        "slug": "analise-economia-juros-agronegocio-90102",
        "title": "Análise econômica: impacto dos juros e exportações no agronegócio | Diário Horizonte",
        "base_plays": 3500,
        "embed_share": 0.61,
    },
    {
        "video_id": "90103",
        "host": "videos.diariohorizonte.com.br",
        "slug": "chuva-intensa-imagens-aereas-centro-90103",
        "title": "Vídeos | Diário Horizonte",  # Generic title -> tests fallback/recovery!
        "base_plays": 5100,
        "embed_share": 0.74,
    },
    {
        "video_id": "90104",
        "host": "videos.diariohorizonte.com.br",
        "slug": "melhores-momentos-final-campeonato-90104",
        "title": "Melhores momentos e gols da vitória na final do campeonato | Vídeos | Diário Horizonte",
        "base_plays": 6400,
        "embed_share": 0.52,
    },
    {
        "video_id": "90105",
        "host": "videos.diariohorizonte.com.br",
        "slug": "guia-pratico-proteger-dados-golpes-digitais-90105",
        "title": "Guia prático: 5 passos para se proteger de golpes digitais | Diário Horizonte",
        "base_plays": 2900,
        "embed_share": 0.79,
    },
    {
        "video_id": "90106",
        "host": "videos.diariohorizonte.com.br",
        "slug": "bastidores-festival-cultura-gastronomia-90106",
        "title": "Bastidores do festival de cultura e gastronomia no centro histórico | Vídeos | Diário Horizonte",
        "base_plays": 2400,
        "embed_share": 0.44,
    },
    {
        "video_id": "1.800412",
        "host": "diariohorizonte.com.br",
        "slug": "/economia/exportacoes-agronegocio-recorde-1.800412",
        "title": "Exportações do agronegócio batem recorde no trimestre | Diário Horizonte",
        "base_plays": 2800,
        "embed_share": 0.0,
    },
    {
        "video_id": "1.800519",
        "host": "diariohorizonte.com.br",
        "slug": "/cidades/novo-corredor-transporte-regiao-central-1.800519",
        "title": "Novo corredor de transporte reduz tempo de viagem em 30% | Diário Horizonte",
        "base_plays": 3100,
        "embed_share": 0.0,
    },
    {
        "video_id": "1.800605",
        "host": "diariohorizonte.com.br",
        "slug": "/tecnologia/hub-inovacao-bolsas-ia-1.800605",
        "title": "Hub de inovação abre bolsas em inteligência artificial | Diário Horizonte",
        "base_plays": 1950,
        "embed_share": 0.0,
    },
)


def _slugify(text: str) -> str:
    import re
    from editorial_pipeline.enrichment.sentiment import strip_accents

    clean = strip_accents(text.lower())
    clean = re.sub(r"[^a-z0-9]+", "-", clean).strip("-")
    return clean[:64]


@dataclass(frozen=True)
class SyntheticArticle:
    article_id: str
    section_raw: str
    title: str
    published_at: datetime
    author_raw: str
    url_path: str
    page_path: str
    virality: float
    is_evergreen: bool
    is_negative_seed: bool


class SyntheticNewsroomSource:
    """Deterministic synthetic provider for both GA4DataSource and CMSAndHRSource."""

    def __init__(self, reference_end_date: date, history_days: int = 60, seed: int = 42) -> None:
        self.reference_end_date = reference_end_date
        self.history_days = history_days
        self.seed = seed
        self._articles: list[SyntheticArticle] = []
        self._articles_by_pub_date: dict[date, list[SyntheticArticle]] = {}
        self._generate_article_catalog()

    def _rng(self, *keys: object) -> random.Random:
        digest = hashlib.sha256(
            f"{self.seed}|{'|'.join(str(k) for k in keys)}".encode("utf-8")
        ).hexdigest()
        return random.Random(int(digest[:16], 16))

    def _generate_article_catalog(self) -> None:
        """Create realistic catalog spanning 30 days before the window up to reference_end_date."""
        rng = random.Random(self.seed)
        start_pub = self.reference_end_date - timedelta(days=self.history_days + 30)
        total_days = (self.reference_end_date - start_pub).days + 1
        sections = list(SECTION_CATALOG.keys())
        section_weights = [SECTION_CATALOG[s]["weight"] for s in sections]

        seq = 100001
        for offset in range(total_days):
            pub_day = start_pub + timedelta(days=offset)
            # Weekday newsrooms publish more articles than weekends
            n_articles = rng.randint(5, 8) if pub_day.weekday() < 5 else rng.randint(3, 5)
            day_list: list[SyntheticArticle] = []
            for idx in range(n_articles):
                seq += 1
                section = rng.choices(sections, weights=section_weights, k=1)[0]
                meta = SECTION_CATALOG[section]
                is_neg = rng.random() < 0.44
                pool = meta["headlines_neg"] if is_neg else meta["headlines_pos"]
                base_title = rng.choice(pool)
                # Subtle headline variant for uniqueness across days
                tag_suffix = ""
                if rng.random() < 0.25:
                    tag_suffix = rng.choice(
                        [" em 2026", " nesta semana", "; veja detalhes", " — análise completa"]
                    )
                title = f"{base_title}{tag_suffix}"
                article_id = f"1.{seq}"
                slug = _slugify(base_title)
                page_path = f"/{meta['slug']}/{slug}-{article_id}"
                url_path = f"https://diariohorizonte.com.br{page_path}"
                author = rng.choice(MESSY_BYLINES)
                pub_dt = datetime(
                    pub_day.year,
                    pub_day.month,
                    pub_day.day,
                    rng.randint(6, 21),
                    rng.randint(0, 59),
                    0,
                )
                # Log-normal virality so some articles become realistic viral hits
                virality = min(5.5, max(0.35, rng.lognormvariate(0.0, 0.55)))
                is_evergreen = section in {"Economia", "Tecnologia", "Emprego & Carreira", "Saúde", "Opinião"} and (
                    rng.random() < 0.45
                )

                art = SyntheticArticle(
                    article_id=article_id,
                    section_raw=section,
                    title=title,
                    published_at=pub_dt,
                    author_raw=author,
                    url_path=url_path,
                    page_path=page_path,
                    virality=virality,
                    is_evergreen=is_evergreen,
                    is_negative_seed=is_neg,
                )
                self._articles.append(art)
                day_list.append(art)
            self._articles_by_pub_date[pub_day] = day_list

    # --- CMSAndHRSource ---

    def fetch_cms_articles(self, target_date: date) -> list[dict[str, Any]]:
        return [
            {
                "id": a.article_id,
                "section_raw": a.section_raw,
                "title": a.title,
                "published_at": a.published_at,
                "author": a.author_raw,
                "url_path": a.url_path,
            }
            for a in self._articles_by_pub_date.get(target_date, [])
        ]

    def fetch_hr_staff_names(self) -> list[str]:
        return list(FICTIONAL_HR_ROSTER)

    # --- GA4DataSource ---

    def _article_daily_views(self, art: SyntheticArticle, day: date, rng: random.Random) -> int:
        age = (day - art.published_at.date()).days
        if age < 0:
            return 0

        meta = SECTION_CATALOG[art.section_raw]
        # Decay curve: sharp peak on D0-D1, long-tail for evergreens & occasional viral resurgences
        if age == 0:
            decay = 1.00
        elif age == 1:
            decay = 0.58
        elif age == 2:
            decay = 0.24
        elif age <= 7:
            decay = 0.14 / (age - 1)
        elif age <= 30:
            decay = 0.045 if art.is_evergreen else 0.008
        else:
            decay = 0.028 if art.is_evergreen else 0.002

        # Realistic behavioral insight: negative headlines spike harder on D0-D1,
        # while positive/service headlines sustain longer evergreen tail
        sentiment_mult = 1.18 if (art.is_negative_seed and age <= 1) else (1.22 if (not art.is_negative_seed and age >= 7) else 0.96)
        weekday_mult = 1.08 if day.weekday() < 5 else 0.84

        # Occasional late viral resurgence (cauda longa viralization)
        if age >= 10 and art.is_evergreen and rng.random() < 0.015:
            decay *= 6.5

        expected = meta["base_views"] * art.virality * decay * sentiment_mult * weekday_mult
        if expected < 12:
            return 0
        return max(10, int(expected * rng.uniform(0.82, 1.20)))

    def fetch_article_audience(
        self, property_id: str, start_dt: date, end_dt: date
    ) -> list[dict[str, Any]]:
        rng = self._rng("articles", property_id, start_dt)
        rows: list[dict[str, Any]] = []
        for art in self._articles:
            views = self._article_daily_views(art, start_dt, rng)
            if views <= 0:
                continue
            meta = SECTION_CATALOG[art.section_raw]
            total_users = max(1, int(views * rng.uniform(0.68, 0.82)))
            active_users = max(1, int(total_users * rng.uniform(0.82, 0.94)))
            sessions = max(total_users, int(total_users * rng.uniform(1.04, 1.18)))

            # Positive/explanatory pieces have slightly deeper scroll & engagement time
            eng_boost = 0.91 if art.is_negative_seed else 1.14
            scroll_rate = min(0.92, meta["scroll_rate"] * eng_boost * rng.uniform(0.92, 1.08))
            scrolled_users = int(total_users * scroll_rate)
            engaged_sessions = int(sessions * min(0.90, scroll_rate * 1.05))
            avg_eng = meta["eng_sec"] * eng_boost * rng.uniform(0.86, 1.16)
            total_eng_dur = int(active_users * avg_eng)

            rows.append(
                {
                    "page_path": art.page_path,
                    "screen_page_views": views,
                    "user_engagement_duration": total_eng_dur,
                    "total_users": total_users,
                    "scrolled_users": scrolled_users,
                    "active_users": active_users,
                    "sessions": sessions,
                    "engaged_sessions": engaged_sessions,
                }
            )
            # Simulate occasional query/AMP duplicate path variant for same article ID
            if rng.random() < 0.08:
                extra_views = max(5, int(views * 0.07))
                rows.append(
                    {
                        "page_path": art.page_path,
                        "screen_page_views": extra_views,
                        "user_engagement_duration": int(extra_views * 45),
                        "total_users": max(1, int(extra_views * 0.78)),
                        "scrolled_users": max(1, int(extra_views * 0.45)),
                        "active_users": max(1, int(extra_views * 0.70)),
                        "sessions": max(1, int(extra_views * 0.85)),
                        "engaged_sessions": max(1, int(extra_views * 0.55)),
                    }
                )
        return rows

    def fetch_home_cities(
        self, property_id: str, start_dt: date, end_dt: date
    ) -> list[dict[str, Any]]:
        rng = self._rng("home_cities", property_id, start_dt)
        outlet_scale = {"100000001": 1.0, "100000002": 0.42, "100000003": 0.58}.get(property_id, 0.5)
        weekday_mult = 1.12 if start_dt.weekday() < 5 else 0.85

        rows: list[dict[str, Any]] = []
        for city, region, weight in CITIES_POOL:
            base = 4200 * outlet_scale * weight * weekday_mult
            spv = max(15, int(base * rng.uniform(0.85, 1.18)))
            sessions = max(10, int(spv * rng.uniform(0.62, 0.74)))
            users = max(8, int(sessions * rng.uniform(0.76, 0.88)))
            rows.append(
                {
                    "city": city,
                    "region": region,
                    "screen_page_views": spv,
                    "sessions": sessions,
                    "total_users": users,
                }
            )
        return rows

    def fetch_home_regions(
        self, property_id: str, start_dt: date, end_dt: date, regional_paths: Sequence[str]
    ) -> list[dict[str, Any]]:
        rng = self._rng("home_regions", property_id, start_dt)
        path_weights = {
            "/regiao-metropolitana": 1.45,
            "/regiao-central": 1.15,
            "/regiao-sul": 0.92,
            "/regiao-norte": 0.84,
            "/regiao-leste": 0.78,
            "/regiao-oeste": 0.72,
            "/regiao-serrana": 0.65,
            "/regiao-litoral": 0.88,
        }
        rows: list[dict[str, Any]] = []
        for path in regional_paths:
            pw = path_weights.get(path, 0.6)
            for city, region, cw in CITIES_POOL[:10]:
                spv = max(5, int(480 * pw * cw * rng.uniform(0.78, 1.25)))
                sessions = max(3, int(spv * rng.uniform(0.65, 0.78)))
                users = max(3, int(sessions * rng.uniform(0.78, 0.90)))
                rows.append(
                    {
                        "city": city,
                        "region": region,
                        "unified_page_path": path,
                        "screen_page_views": spv,
                        "sessions": sessions,
                        "total_users": users,
                    }
                )
        return rows

    def fetch_article_events(
        self, property_id: str, start_dt: date, end_dt: date, event_names: Sequence[str]
    ) -> list[dict[str, Any]]:
        if property_id != "100000001":
            # Secondary outlets contribute a smaller share of events
            prop_scale = 0.22
        else:
            prop_scale = 1.0

        rng = self._rng("events", property_id, start_dt)
        rows: list[dict[str, Any]] = []
        allowed = set(event_names)

        for art in self._articles:
            views = self._article_daily_views(art, start_dt, rng)
            if views < 40:
                continue
            meta = SECTION_CATALOG[art.section_raw]
            sub_rate = meta["sub_rate"] * (1.18 if not art.is_negative_seed else 0.92)
            v = views * prop_scale

            audio_plays = int(v * rng.uniform(0.025, 0.055))
            audio_pauses = int(audio_plays * rng.uniform(0.32, 0.50))
            audio_ended = int(audio_plays * rng.uniform(0.42, 0.68))

            event_counts = {
                "article_audio_play": audio_plays,
                "article_audio_pause": audio_pauses,
                "article_audio_ended": audio_ended,
                "click_subscription": int(v * sub_rate * rng.uniform(0.8, 1.2)),
                "subscribe_sidebar_cta": int(v * sub_rate * 0.48 * rng.uniform(0.7, 1.3)),
                "subscribe-menu-cta": int(v * sub_rate * 0.34 * rng.uniform(0.7, 1.3)),
                "click_whatsapp_header": int(v * rng.uniform(0.008, 0.018)),
                "digital-edition-menu": int(v * rng.uniform(0.003, 0.009)),
                "contact-submit": int(v * rng.uniform(0.0005, 0.002)),
                "share": int(v * rng.uniform(0.015, 0.042)),
                "radio-play": int(v * rng.uniform(0.004, 0.012)),
                "radio-next": int(v * rng.uniform(0.002, 0.006)),
                "radio-prev": int(v * rng.uniform(0.001, 0.004)),
                "newsletter_submit": int(v * sub_rate * 0.72 * rng.uniform(0.75, 1.25)),
                "user_access_key_used": int(v * sub_rate * 0.25 * rng.uniform(0.6, 1.4)),
                "click-whatsapp-sidebar": int(v * rng.uniform(0.006, 0.015)),
                "view_search_results": int(v * rng.uniform(0.010, 0.025)),
            }

            for ev_name, count in event_counts.items():
                if count > 0 and ev_name in allowed:
                    rows.append(
                        {
                            "page_path": art.page_path,
                            "page_title": f"{art.title} | Diário Horizonte",
                            "event_name": ev_name,
                            "event_count": count,
                        }
                    )
        return rows

    def fetch_monthly_site_kpis(
        self,
        property_id: str,
        start_dt: date,
        end_dt: date,
        web_stories_fragment: str,
    ) -> dict[str, Any]:
        rng = self._rng("monthly", property_id, start_dt.year, start_dt.month)
        days_in_month = calendar.monthrange(start_dt.year, start_dt.month)[1]
        elapsed_days = (end_dt - start_dt).days + 1
        fraction = elapsed_days / days_in_month

        # Subtle upward growth trend across months
        month_idx = (start_dt.year - 2026) * 12 + start_dt.month
        growth = 1.0 + 0.032 * max(0, month_idx - 6)
        seasonal = 1.0 + 0.06 * math.sin(start_dt.month * 0.8)

        base_pv = int(14_800_000 * growth * seasonal * fraction * rng.uniform(0.95, 1.06))
        screen_view = int(base_pv * rng.uniform(0.11, 0.15))
        web_stories_pv = int(base_pv * rng.uniform(0.08, 0.13))
        video_play = int(base_pv * rng.uniform(0.045, 0.068))
        total_views = base_pv + screen_view

        # Non-additive user deduplication curve: unique users scale sub-linearly with elapsed days!
        dedup_factor = fraction ** 0.72
        total_users = int(4_100_000 * growth * seasonal * dedup_factor * rng.uniform(0.95, 1.05))
        active_users = int(total_users * rng.uniform(0.84, 0.90))
        new_users = int(total_users * rng.uniform(0.56, 0.64))
        sessions = int(base_pv * rng.uniform(0.46, 0.52))
        avg_eng_per_active = rng.uniform(148.0, 186.0)
        total_engagement_sec = int(active_users * avg_eng_per_active)
        avg_session_sec = round(rng.uniform(118.0, 152.0), 2)
        pv_per_user = round(total_views / max(1, total_users), 4)

        return {
            "page_view": base_pv,
            "screen_view": screen_view,
            "video_play": video_play,
            "page_view_web_stories": web_stories_pv,
            "total_views": total_views,
            "sessions": sessions,
            "total_users": total_users,
            "active_users": active_users,
            "new_users": new_users,
            "total_engagement_sec": total_engagement_sec,
            "avg_session_duration_sec": avg_session_sec,
            "pageviews_per_user": pv_per_user,
        }

    def fetch_video_plays(
        self,
        property_id: str,
        start_dt: date,
        end_dt: date,
        allowed_hostnames: Sequence[str],
    ) -> list[dict[str, Any]]:
        allowed_set = {h.lower() for h in allowed_hostnames}
        rows: list[dict[str, Any]] = []
        cursor = start_dt
        while cursor <= end_dt:
            rng = self._rng("videos", property_id, cursor)
            weekday_mult = 1.12 if cursor.weekday() < 5 else 0.82
            date_compact = cursor.strftime("%Y%m%d")

            for vid in VIDEO_CATALOG:
                if vid["host"].lower() not in allowed_set:
                    continue
                total_plays = max(20, int(vid["base_plays"] * weekday_mult * rng.uniform(0.65, 1.45)))
                embed_share = vid["embed_share"]
                if embed_share > 0:
                    embed_plays = int(total_plays * embed_share)
                    direct_plays = total_plays - embed_plays
                    # Emit BOTH /embed/<slug> and /<slug> rows to exercise canonicalization!
                    rows.append(
                        {
                            "raw_date": date_compact,
                            "host_name": vid["host"],
                            "page_path": f"/embed/{vid['slug']}",
                            "page_title": "Vídeos | Diário Horizonte",
                            "plays": embed_plays,
                        }
                    )
                    rows.append(
                        {
                            "raw_date": date_compact,
                            "host_name": vid["host"],
                            "page_path": f"/{vid['slug']}",
                            "page_title": vid["title"],
                            "plays": direct_plays,
                        }
                    )
                else:
                    rows.append(
                        {
                            "raw_date": date_compact,
                            "host_name": vid["host"],
                            "page_path": vid["slug"],
                            "page_title": vid["title"],
                            "plays": total_plays,
                        }
                    )
            cursor += timedelta(days=1)
        return rows
