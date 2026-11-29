"""Dictionnaire de compétences et règles de classification des métiers (ADIA-11).

Les compétences sont extraites du texte des offres par expressions régulières à
frontières de mots : « java » ne correspond pas à « javascript », « sql » ne
correspond pas à « postgresql », « c++ » et « c# » sont reconnus.
"""
from __future__ import annotations

import re

# nom canonique -> variantes (en minuscules, FR/EN)
SKILL_ALIASES: dict[str, list[str]] = {
    # Langages
    "python": ["python"], "sql": ["sql"], "java": ["java"], "javascript": ["javascript"],
    "typescript": ["typescript"], "c++": ["c++"], "c#": ["c#"], "scala": ["scala"], "go": ["golang"],
    "rust": ["rust"], "bash": ["bash"], "kotlin": ["kotlin"], "swift": ["swift"],
    # Big Data / data engineering
    "spark": ["spark", "pyspark"], "hadoop": ["hadoop"], "kafka": ["kafka"], "airflow": ["airflow"],
    "hudi": ["hudi"], "databricks": ["databricks"], "snowflake": ["snowflake"], "dbt": ["dbt"], "etl": ["etl"],
    # DevOps / cloud
    "docker": ["docker"], "kubernetes": ["kubernetes", "k8s"], "terraform": ["terraform"],
    "ansible": ["ansible"], "jenkins": ["jenkins"], "ci/cd": ["ci/cd", "cicd"], "git": ["git", "gitlab"],
    "linux": ["linux"], "aws": ["aws", "amazon web services"], "azure": ["azure"],
    "gcp": ["gcp", "google cloud"],
    # IA / data science
    "machine learning": ["machine learning", "apprentissage automatique"],
    "deep learning": ["deep learning", "apprentissage profond"],
    "nlp": ["nlp", "natural language processing", "traitement du langage naturel"],
    "llm": ["llm", "llms", "large language model"], "rag": ["rag"], "langchain": ["langchain"],
    "hugging face": ["hugging face", "huggingface"], "mlops": ["mlops"],
    "computer vision": ["computer vision", "vision par ordinateur"],
    "tensorflow": ["tensorflow"], "pytorch": ["pytorch"], "scikit-learn": ["scikit-learn", "sklearn"],
    "pandas": ["pandas"], "numpy": ["numpy"], "statistics": ["statistics", "statistiques", "statistique"],
    # BI
    "tableau": ["tableau"], "power bi": ["power bi", "powerbi"], "superset": ["superset"],
    "grafana": ["grafana"], "excel": ["excel"],
    # Web / backend / mobile
    "react": ["react", "reactjs"], "angular": ["angular"], "vue.js": ["vue.js", "vuejs"],
    "node.js": ["node.js", "nodejs"], "spring boot": ["spring boot", "springboot"], "django": ["django"],
    "flask": ["flask"], "fastapi": ["fastapi"], "flutter": ["flutter"],
    # Bases de données
    "postgresql": ["postgresql", "postgres"], "mysql": ["mysql"], "mongodb": ["mongodb"],
    "redis": ["redis"], "elasticsearch": ["elasticsearch"],
    # Sécurité
    "cybersecurity": ["cybersecurity", "cybersécurité", "cyber security"], "siem": ["siem"],
    "pentest": ["pentest", "penetration testing"],
    # Méthodes
    "agile": ["agile", "scrum"],
}

_BOUNDARY_BEFORE = r"(?<![a-z0-9+#])"
_BOUNDARY_AFTER = r"(?![a-z0-9+#])"

# Cas particuliers : « tableau de bord » ne doit pas compter comme l'outil Tableau.
_SPECIAL_PATTERNS = {
    "tableau": _BOUNDARY_BEFORE + r"tableau" + _BOUNDARY_AFTER + r"(?! de bord)",
}


def _build_patterns() -> dict[str, str]:
    patterns = {}
    for skill, aliases in SKILL_ALIASES.items():
        alternatives = "|".join(re.escape(alias) for alias in aliases)
        patterns[skill] = f"{_BOUNDARY_BEFORE}(?:{alternatives}){_BOUNDARY_AFTER}"
    patterns.update(_SPECIAL_PATTERNS)
    return patterns


SKILL_PATTERNS: dict[str, str] = _build_patterns()

# (expression régulière sur le titre en minuscules, catégorie) — la première règle gagne.
CATEGORY_RULES: list[tuple[str, str]] = [
    (r"data scien|scientist", "Data Science"),
    (r"machine learning|ml engineer|\bia\b|ai engineer|\bnlp\b|deep learning|intelligence artificielle|\bllm\b",
     "IA / Machine Learning"),
    (r"data engineer|big data|ingénieur data|ingenieur data|\betl\b|data architect", "Data Engineering"),
    (r"cyber|sécurité|securite|security|pentest", "Cybersécurité"),
    (r"data analyst|analyste|business intelligence|\bbi\b|reporting", "Data Analyse / BI"),
    (r"devops|\bsre\b|cloud|infrastructure|platform|sysops|site reliability", "DevOps / Cloud"),
    (r"mobile|android|\bios\b|flutter|react native", "Développement Mobile"),
    (r"full ?stack|front|back|developer|développeur|developpeur|software|\bweb\b|\bjava\b",
     "Développement Web / Logiciel"),
]
DEFAULT_CATEGORY = "Autre"
