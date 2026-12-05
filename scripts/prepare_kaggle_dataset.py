"""Prépare le jeu de données Kaggle « Data Science Job Postings & Skills » pour le producteur Kafka.

POURQUOI CE SCRIPT ?
  Le jeu de données Kaggle est découpé en 3 fichiers reliés par la colonne « job_link » :
    - job_postings.csv : titre, entreprise, lieu, date, niveau...  (pas de texte long)
    - job_summary.csv  : la description complète de l'offre (le texte à analyser en NLP)
    - job_skills.csv   : une liste de compétences par offre (non utilisée : notre pipeline les extrait lui-même)
  Le producteur (producer/producer.py, mode csv) lit UN SEUL fichier qui contient le titre ET la description.
  Ce script joint donc job_postings.csv et job_summary.csv et écrit data/jobs_merged.csv.
  Il ne modifie ni le producteur ni le pipeline : il s'exécute une seule fois, avant le rejeu.

UTILISATION (depuis la racine du projet, là où se trouve docker-compose.yml) :
    python scripts/prepare_kaggle_dataset.py
  ou en précisant les dossiers :
    python scripts/prepare_kaggle_dataset.py --data-dir data --output data/jobs_merged.csv
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import sys
from collections import Counter
from pathlib import Path

# Les descriptions peuvent dépasser la limite par défaut de Python (131 072 caractères par champ) ;
# on la relève très haut pour qu'une longue description ne fasse pas planter la lecture.
csv.field_size_limit(10**9)

# Colonnes du fichier de sortie. Leurs noms sont ceux que le producteur reconnaît déjà
# (voir csv_events() dans producer/producer.py) : aucune modification du producteur n'est nécessaire.
# Longueur maximale d'une description dans le fichier produit. Le lecteur CSV du producteur refuse un champ de plus de
# 131 072 caractères (limite par défaut de Python) : une seule description trop longue ferait planter tout le rejeu.
# Les vraies descriptions font quelques milliers de caractères ; 100 000 est donc une simple protection.
MAX_SUMMARY_CHARS = 100_000

OUTPUT_COLUMNS = ["job_id", "job_title", "company", "job_location", "first_seen",
                  "job_level", "job_type", "job_summary"]


def make_job_id(job_link: str) -> str:
    """Fabrique un identifiant court et STABLE à partir du lien de l'offre.

    - md5 transforme le lien en une empreinte de 32 caractères ; le même lien donne toujours la même empreinte.
    - On garde les 12 premiers caractères : assez pour qu'il n'y ait pas de collision sur ~12 000 offres.
    - Stable = si on relance le script, la même offre garde le même job_id, donc l'upsert Hudi ne crée pas de doublon.
    """
    return hashlib.md5(job_link.strip().encode("utf-8")).hexdigest()[:12]


def build_location(job_location: str, search_country: str) -> str:
    """Ajoute le pays à la localisation, car le fichier ne donne que « Ville, État » (ex. « New Haven, CT »).

    Le producteur lit le PREMIER élément comme ville et le DERNIER comme pays. Sans correction, « CT » (l'état)
    serait pris pour le pays. On ajoute donc le pays réel (colonne search_country) à la fin.
    Cas particulier : si la localisation est déjà le pays (« United States »), on ne la répète pas.
    """
    location = (job_location or "").strip()
    country = (search_country or "").strip()
    if not location:
        return ""
    if not country or location.lower() == country.lower():
        return location
    return f"{location}, {country}"


def load_summaries(path: Path) -> dict[str, str]:
    """Lit job_summary.csv et renvoie un dictionnaire {job_link: description}.

    Un dictionnaire permet de retrouver la description d'une offre instantanément à partir de son lien
    (environ 12 000 descriptions : cela tient sans problème en mémoire).
    """
    summaries: dict[str, str] = {}
    with path.open(newline="", encoding="utf-8", errors="replace") as handle:
        for row in csv.DictReader(handle):
            link = (row.get("job_link") or "").strip()
            text = (row.get("job_summary") or "").strip()
            if link and text:
                summaries[link] = text
    return summaries


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", default="data", help="dossier qui contient job_postings.csv et job_summary.csv")
    parser.add_argument("--output", default="data/jobs_merged.csv", help="fichier CSV produit")
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    postings_path, summary_path = data_dir / "job_postings.csv", data_dir / "job_summary.csv"
    for path in (postings_path, summary_path):
        if not path.exists():
            sys.exit(f"Fichier introuvable : {path}")

    summaries = load_summaries(summary_path)
    print(f"[prepare] {len(summaries)} descriptions lues dans {summary_path.name}")

    # Compteurs pour le rapport final : combien d'offres lues, écrites, ignorées, et pourquoi.
    stats = Counter()
    months: Counter = Counter()      # nombre d'offres par mois (AAAA-MM), d'après la colonne first_seen
    seen_ids: set[str] = set()       # pour détecter d'éventuels job_id en double

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with postings_path.open(newline="", encoding="utf-8", errors="replace") as src, \
            output.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.DictWriter(dst, fieldnames=OUTPUT_COLUMNS)
        writer.writeheader()
        for row in csv.DictReader(src):
            stats["lues"] += 1
            link = (row.get("job_link") or "").strip()
            title = (row.get("job_title") or "").strip()
            summary = summaries.get(link)
            if not link or not title:
                stats["ignorées : sans lien ou sans titre"] += 1
                continue
            if not summary:
                stats["ignorées : sans description"] += 1  # sans texte, rien à analyser en NLP
                continue
            if len(summary) > MAX_SUMMARY_CHARS:
                summary = summary[:MAX_SUMMARY_CHARS]  # protection (voir MAX_SUMMARY_CHARS)
                stats["descriptions tronquées"] += 1
            job_id = make_job_id(link)
            if job_id in seen_ids:
                stats["ignorées : job_id déjà vu"] += 1
                continue
            seen_ids.add(job_id)
            first_seen = (row.get("first_seen") or "").strip()[:10]  # on garde AAAA-MM-JJ
            months[first_seen[:7] or "inconnu"] += 1
            writer.writerow({
                "job_id": job_id,
                "job_title": title,
                "company": (row.get("company") or "").strip(),
                "job_location": build_location(row.get("job_location", ""), row.get("search_country", "")),
                "first_seen": first_seen,
                "job_level": (row.get("job_level") or "").strip(),
                "job_type": (row.get("job_type") or "").strip(),
                "job_summary": summary,
            })
            stats["écrites"] += 1

    print(f"[prepare] fichier écrit : {output}  ({output.stat().st_size / 1_000_000:.1f} Mo)")
    for name, value in stats.items():
        print(f"[prepare]   {name} : {value}")
    print("[prepare] offres par mois de première apparition (first_seen) :")
    for month in sorted(months):
        print(f"[prepare]   {month} : {months[month]}")


if __name__ == "__main__":
    main()