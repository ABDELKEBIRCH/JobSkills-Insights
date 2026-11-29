"""Générateur d'offres d'emploi réalistes pour le sujet ADIA-11.

Le jeu de données Kaggle (LinkedIn Job Postings) demande un compte ; ce générateur
produit un flux comparable, utilisable hors-ligne :

* ~13 métiers de la data / IA / dev / cloud / cyber avec leurs compétences typiques ;
* des tendances dans le temps (LLM, RAG, Databricks en hausse ; Hadoop en baisse) pour
  que le tableau de bord montre de vraies évolutions ;
* des offres mises à jour (même job_id, updated_at plus récent) -> démonstration des
  upserts Hudi ;
* des doublons exacts et du bruit (casse, espaces, HTML, villes manquantes) ->
  démonstration du nettoyage Silver.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

ROLES: dict[str, dict] = {
    "data_scientist": {
        "titles": ["Data Scientist", "Senior Data Scientist", "Junior Data Scientist", "Data Scientist (H/F)"],
        "core": ["python", "sql", "machine learning", "statistics"],
        "optional": ["pandas", "scikit-learn", "tensorflow", "pytorch", "spark", "tableau", "deep learning",
                     "nlp", "git", "aws", "docker", "llm", "mlops", "azure", "databricks"],
        "weight": 12,
    },
    "data_engineer": {
        "titles": ["Data Engineer", "Ingénieur Big Data", "Senior Data Engineer", "Ingénieur Data (H/F)", "Cloud Data Engineer"],
        "core": ["python", "sql", "spark", "etl"],
        "optional": ["kafka", "airflow", "hadoop", "docker", "kubernetes", "aws", "azure", "gcp", "snowflake",
                     "databricks", "dbt", "scala", "postgresql", "terraform", "git", "hudi", "ci/cd"],
        "weight": 14,
    },
    "data_analyst": {
        "titles": ["Data Analyst", "Analyste de données", "Junior Data Analyst", "Data Analyst (H/F)"],
        "core": ["sql", "excel"],
        "optional": ["power bi", "tableau", "python", "statistics", "pandas", "superset", "grafana", "git", "snowflake"],
        "weight": 12,
    },
    "ml_engineer": {
        "titles": ["Machine Learning Engineer", "ML Engineer", "Ingénieur Machine Learning", "AI Engineer"],
        "core": ["python", "machine learning", "docker"],
        "optional": ["pytorch", "tensorflow", "mlops", "kubernetes", "aws", "gcp", "azure", "llm", "rag",
                     "langchain", "hugging face", "deep learning", "git", "ci/cd", "fastapi", "computer vision"],
        "weight": 9,
    },
    "nlp_engineer": {
        "titles": ["NLP Engineer", "Ingénieur NLP", "Ingénieur IA Générative", "LLM Engineer"],
        "core": ["python", "nlp", "deep learning"],
        "optional": ["pytorch", "hugging face", "llm", "rag", "langchain", "tensorflow", "docker", "fastapi",
                     "git", "aws", "mlops", "elasticsearch"],
        "weight": 5,
    },
    "devops": {
        "titles": ["DevOps Engineer", "Ingénieur DevOps", "SRE", "Site Reliability Engineer"],
        "core": ["docker", "linux", "ci/cd"],
        "optional": ["kubernetes", "terraform", "ansible", "jenkins", "aws", "azure", "gcp", "bash", "python",
                     "git", "grafana", "postgresql"],
        "weight": 10,
    },
    "cloud_architect": {
        "titles": ["Architecte Cloud", "Cloud Architect", "Cloud Engineer"],
        "core": ["aws", "kubernetes", "terraform"],
        "optional": ["azure", "gcp", "docker", "linux", "ci/cd", "python", "ansible", "grafana", "git"],
        "weight": 4,
    },
    "backend": {
        "titles": ["Backend Developer", "Développeur Back-end", "Développeur Java", "Software Engineer", "Développeur Python"],
        "core": ["git", "sql"],
        "optional": ["java", "spring boot", "python", "django", "flask", "fastapi", "node.js", "postgresql",
                     "mysql", "mongodb", "redis", "docker", "kubernetes", "kafka", "ci/cd", "c#", "kotlin"],
        "weight": 14,
    },
    "fullstack": {
        "titles": ["Full Stack Developer", "Développeur Full Stack", "Développeur Web", "Fullstack Engineer"],
        "core": ["javascript", "git"],
        "optional": ["react", "node.js", "typescript", "angular", "vue.js", "postgresql", "mongodb", "docker",
                     "python", "django", "ci/cd", "mysql", "redis"],
        "weight": 12,
    },
    "frontend": {
        "titles": ["Frontend Developer", "Développeur Front-end", "Développeur React", "Développeur Angular"],
        "core": ["javascript", "git"],
        "optional": ["react", "typescript", "angular", "vue.js", "ci/cd", "node.js"],
        "weight": 6,
    },
    "mobile": {
        "titles": ["Développeur Mobile", "Mobile Developer", "Développeur Android", "Développeur iOS", "Flutter Developer"],
        "core": ["git"],
        "optional": ["flutter", "kotlin", "swift", "react", "typescript", "java", "ci/cd", "mongodb"],
        "weight": 4,
    },
    "bi_analyst": {
        "titles": ["Analyste BI", "BI Developer", "Business Intelligence Analyst", "Consultant BI"],
        "core": ["sql", "power bi"],
        "optional": ["tableau", "excel", "etl", "snowflake", "azure", "python", "statistics", "superset", "git"],
        "weight": 6,
    },
    "cyber": {
        "titles": ["Analyste Cybersécurité", "Cybersecurity Analyst", "Ingénieur Sécurité", "Pentester"],
        "core": ["cybersecurity", "linux"],
        "optional": ["siem", "pentest", "python", "bash", "aws", "azure", "docker", "kubernetes", "git"],
        "weight": 5,
    },
}

# Évolution de la popularité (début de période -> fin de période)
TRENDS: dict[str, tuple[float, float]] = {
    "llm": (0.1, 2.6), "rag": (0.0, 2.6), "langchain": (0.0, 2.4), "hugging face": (0.3, 2.0),
    "mlops": (0.5, 1.8), "databricks": (0.6, 1.9), "snowflake": (0.7, 1.6), "dbt": (0.5, 1.8),
    "kubernetes": (0.8, 1.5), "terraform": (0.8, 1.4), "kafka": (0.9, 1.4), "airflow": (0.9, 1.5),
    "hudi": (0.2, 1.4), "hadoop": (1.8, 0.35), "power bi": (1.0, 1.4), "tensorflow": (1.3, 0.8),
    "angular": (1.2, 0.8), "jenkins": (1.3, 0.8),
}

DISPLAY: dict[str, list[str]] = {
    "python": ["Python", "python"], "sql": ["SQL", "sql"], "kubernetes": ["Kubernetes", "K8s"],
    "postgresql": ["PostgreSQL", "Postgres"], "scikit-learn": ["scikit-learn", "Scikit-Learn", "sklearn"],
    "gcp": ["GCP", "Google Cloud"], "node.js": ["Node.js", "NodeJS"], "ci/cd": ["CI/CD"],
    "machine learning": ["Machine Learning", "machine learning", "apprentissage automatique"],
    "statistics": ["statistics", "statistiques"], "deep learning": ["Deep Learning", "apprentissage profond"],
    "hugging face": ["Hugging Face", "HuggingFace"], "power bi": ["Power BI"], "spark": ["Spark", "PySpark"],
    "aws": ["AWS", "Amazon Web Services"], "nlp": ["NLP", "traitement du langage naturel"],
    "llm": ["LLM", "LLMs"], "rag": ["RAG"], "etl": ["ETL"], "vue.js": ["Vue.js"],
    "spring boot": ["Spring Boot"], "cybersecurity": ["cybersécurité", "cybersecurity"],
    "computer vision": ["computer vision", "vision par ordinateur"], "c#": ["C#"], "c++": ["C++"],
    "javascript": ["JavaScript"], "typescript": ["TypeScript"], "mongodb": ["MongoDB"], "mysql": ["MySQL"],
    "fastapi": ["FastAPI"], "dbt": ["dbt"], "mlops": ["MLOps"], "siem": ["SIEM"], "git": ["Git"],
    "pytorch": ["PyTorch"], "tensorflow": ["TensorFlow"], "langchain": ["LangChain"], "pandas": ["Pandas"],
    "tableau": ["Tableau"], "hadoop": ["Hadoop"], "excel": ["Excel"], "pentest": ["pentest"],
}

CITIES = [("Casablanca", "Maroc", 18), ("Rabat", "Maroc", 10), ("Marrakech", "Maroc", 5), ("Tanger", "Maroc", 6),
          ("Agadir", "Maroc", 3), ("Fès", "Maroc", 3), ("Paris", "France", 14), ("Lyon", "France", 5),
          ("Toulouse", "France", 4), ("Montréal", "Canada", 5), ("Bruxelles", "Belgique", 3), ("Remote", "Remote", 8)]

COMPANIES = ["Atlas Data", "Sahara Tech", "NovaSoft", "Medina Analytics", "BlueOcean Cloud", "Argan Systems",
             "Kasbah Digital", "Orion Labs", "DataBridge", "CloudNine", "Nexus Consulting", "Zenith IT",
             "Helios Software", "Pixel Forge", "Cobalt Security", "Mirage AI", "Tamazight Tech", "Lumen Analytics",
             "Vertex Group", "Oasis Solutions", "Quantum Leap", "Cedar Systems", "NorthStar Data", "Riad Software",
             "Aurora Retail", "FinSight", "HealthBridge", "LogiTrack", "Medi-Connect", "GreenGrid Energy"]

LEVELS = ["Junior", "Confirmé", "Senior", "Stage", "Débutant"]
CONTRACTS = [("CDI", 55), ("CDD", 10), ("Stage", 15), ("Freelance", 10), ("Alternance", 10)]
SOURCES = ["linkedin", "rekrute", "indeed", "welcometothejungle", "emploi.ma"]

EN_TEMPLATES = [
    "We are looking for a {level} {title} to join our team in {city}. You will design, build and maintain "
    "solutions for our clients. Required skills: {skills}. Nice to have: {nice}. We offer {perks}.",
    "As a {title}, you will work with cross-functional teams on high-impact projects. You must be proficient in "
    "{skills}. Experience with {nice} is a plus. Location: {city}.",
    "<p>Join {company} as <b>{title}</b>.</p><ul><li>Required: {skills}</li><li>Appreciated: {nice}</li></ul>"
    "<p>{perks}</p>",
]
FR_TEMPLATES = [
    "Nous recherchons un(e) {title} {level} pour renforcer notre équipe à {city}. Vos missions : concevoir, "
    "développer et maintenir des solutions robustes. Compétences requises : {skills}. Appréciées : {nice}. "
    "Nous offrons {perks}.",
    "Rattaché(e) au directeur technique, vous participez à des projets à forte valeur ajoutée. Vous maîtrisez "
    "{skills}. Une expérience avec {nice} est un plus. Poste basé à {city}.",
    "<p>{company} recrute un(e) <b>{title}</b>.</p><ul><li>Profil : {skills}</li><li>Atouts : {nice}</li></ul>"
    "<p>{perks}</p>",
]
PERKS_EN = ["a hybrid work model and training budget", "flexible hours and a competitive package",
            "remote-friendly work and health insurance"]
PERKS_FR = ["du télétravail partiel et un budget formation", "des horaires flexibles et une rémunération attractive",
            "une mutuelle et un environnement stimulant"]
SALARY_BASE = {"data_scientist": 24000, "data_engineer": 25000, "data_analyst": 17000, "ml_engineer": 28000,
               "nlp_engineer": 28000, "devops": 24000, "cloud_architect": 32000, "backend": 20000,
               "fullstack": 19000, "frontend": 16000, "mobile": 17000, "bi_analyst": 18000, "cyber": 24000}


class JobGenerator:
    """Génère des offres neuves, des mises à jour et des doublons."""

    def __init__(self, seed: int = 42, months: int = 18):
        self.rng = random.Random(seed)
        self.months = months
        self.counter = 0
        self.catalog: dict[str, dict] = {}
        self._role_names = list(ROLES)
        self._role_weights = [ROLES[r]["weight"] for r in self._role_names]

    # ----------------------------------------------------------------- utilitaires
    @staticmethod
    def _now() -> datetime:
        return datetime.now(timezone.utc)

    def _trend(self, skill: str, t: float) -> float:
        start, end = TRENDS.get(skill, (1.0, 1.0))
        return start + (end - start) * t

    def _show(self, skill: str) -> str:
        variants = DISPLAY.get(skill)
        if variants:
            return self.rng.choice(variants)
        return skill.upper() if len(skill) <= 3 else skill.capitalize()

    def _pick_skills(self, role: dict, t: float) -> list[str]:
        skills = [s for s in role["core"] if self.rng.random() < 0.93]
        for s in role["optional"]:
            if self.rng.random() < min(0.9, 0.32 * self._trend(s, t)):
                skills.append(s)
        if not skills:
            skills.append(role["core"][0])
        return skills

    def _build_description(self, role_title: str, skills: list[str], city: str, company: str, level: str) -> str:
        self.rng.shuffle(skills)
        split = max(1, min(len(skills), self.rng.randint(2, 5)))
        required, nice = skills[:split], skills[split:] or skills[:1]
        french = self.rng.random() < 0.55
        template = self.rng.choice(FR_TEMPLATES if french else EN_TEMPLATES)
        perks = self.rng.choice(PERKS_FR if french else PERKS_EN)
        return template.format(title=role_title, level=level.lower(), city=city, company=company,
                               skills=", ".join(self._show(s) for s in required),
                               nice=", ".join(self._show(s) for s in nice), perks=perks)

    # ----------------------------------------------------------------- événements
    def new_offer(self) -> dict:
        self.counter += 1
        role_key = self.rng.choices(self._role_names, weights=self._role_weights)[0]
        role = ROLES[role_key]
        horizon = self.months * 30
        days_ago = int(self.rng.triangular(0, horizon, 0))
        t = 1 - days_ago / horizon
        posted = (self._now() - timedelta(days=days_ago)).replace(hour=9, minute=0, second=0, microsecond=0)
        updated = min(self._now(), posted + timedelta(hours=self.rng.randint(0, 48)))
        city, country, _ = self.rng.choices(CITIES, weights=[c[2] for c in CITIES])[0]
        company = self.rng.choice(COMPANIES)
        title = self.rng.choice(role["titles"])
        level = self.rng.choice(LEVELS)
        skills = self._pick_skills(role, t)
        base = SALARY_BASE[role_key]
        salary_min = salary_max = None
        if self.rng.random() < 0.6:
            salary_min = round(base * self.rng.uniform(0.8, 1.2), -2)
            salary_max = round(salary_min * self.rng.uniform(1.1, 1.4), -2)
        offer = {
            "job_id": f"OFF-{self.counter:06d}",
            "title": title,
            "company": company,
            "city": city,
            "country": country,
            "contract_type": self.rng.choices([c[0] for c in CONTRACTS], weights=[c[1] for c in CONTRACTS])[0],
            "experience_level": level,
            "description": self._build_description(title, skills, city, company, level),
            "posted_date": posted.date().isoformat(),
            "salary_min": salary_min,
            "salary_max": salary_max,
            "source": self.rng.choice(SOURCES),
            "updated_at": updated.isoformat(),
            "event_type": "new",
        }
        self.catalog[offer["job_id"]] = dict(offer)
        return self._add_noise(offer)

    def update_offer(self) -> dict:
        """Même job_id, contenu modifié, updated_at plus récent -> upsert Hudi."""
        job_id = self.rng.choice(list(self.catalog))
        offer = dict(self.catalog[job_id])
        change = self.rng.choice(["salary", "description", "contract"])
        if change == "salary" and offer["salary_min"]:
            factor = self.rng.uniform(1.03, 1.15)
            offer["salary_min"] = round(offer["salary_min"] * factor, -2)
            offer["salary_max"] = round(offer["salary_max"] * factor, -2)
        elif change == "contract":
            offer["contract_type"] = self.rng.choice([c[0] for c in CONTRACTS])
        else:
            extra = self.rng.choice(["llm", "docker", "git", "kubernetes", "mlops", "aws"])
            offer["description"] += f" Mise à jour : une expérience en {self._show(extra)} est désormais requise."
        offer["updated_at"] = self._now().isoformat()
        offer["event_type"] = "update"
        self.catalog[job_id] = dict(offer)
        return self._add_noise(offer)

    def duplicate_offer(self) -> dict:
        """Réémission exacte d'une offre (doublon de diffusion)."""
        job_id = self.rng.choice(list(self.catalog))
        return dict(self.catalog[job_id])

    def next_event(self, update_prob: float = 0.12, duplicate_prob: float = 0.04) -> tuple[dict, str]:
        if not self.catalog:
            return self.new_offer(), "new"
        draw = self.rng.random()
        if draw < duplicate_prob:
            return self.duplicate_offer(), "duplicate"
        if draw < duplicate_prob + update_prob:
            return self.update_offer(), "update"
        return self.new_offer(), "new"

    # ----------------------------------------------------------------- bruit
    def _add_noise(self, offer: dict) -> dict:
        noisy = dict(offer)
        r = self.rng.random
        if r() < 0.25:
            noisy["city"] = self.rng.choice([f"  {offer['city']} ", offer["city"].upper(), offer["city"].lower()])
        if r() < 0.03:
            noisy["city"] = None
        if r() < 0.10:
            noisy["title"] = f" {offer['title'].upper()}  "
        if r() < 0.02:
            noisy["salary_min"], noisy["salary_max"] = 0, 0
        if r() < 0.01:
            noisy["posted_date"] = None  # offre invalide -> quarantaine en Silver
        return noisy


def corrupt(payload: str, rng: random.Random) -> str:
    """Simule un message mal formé (JSON tronqué)."""
    cut = rng.randint(10, max(11, len(payload) // 2))
    return payload[:cut]
