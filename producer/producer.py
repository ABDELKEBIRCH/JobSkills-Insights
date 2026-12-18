#!/usr/bin/env python3
"""Producteur Kafka — sujet ADIA-11 (offres d'emploi).

Deux sources possibles :
  --mode generate : flux simulé (job_generator.py), par défaut ;
  --mode csv      : rejeu d'un CSV Kaggle (LinkedIn Job Postings, Data Science Job Postings...).

Le flux est publié dans le topic « offres » (clé = job_id, donc toutes les versions
d'une même offre vont dans la même partition et restent ordonnées).

Phase 1 (backfill) : N offres envoyées rapidement pour remplir le Data Lake.
Phase 2 (live)     : flux continu à --rate messages/seconde (offres neuves, mises à jour,
                     doublons, quelques messages corrompus).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import random
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

from job_generator import JobGenerator, corrupt


def wait_for_kafka(bootstrap: str, retries: int = 40) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for attempt in range(1, retries + 1):
        try:
            admin.list_topics(timeout=5)
            print(f"[producer] Kafka disponible ({bootstrap})", flush=True)
            return
        except Exception as exc:  # noqa: BLE001
            print(f"[producer] attente de Kafka ({attempt}/{retries}) : {exc}", flush=True)
            time.sleep(3)
    sys.exit("Kafka injoignable")


# ----------------------------------------------------------------------- source CSV
def _first(row: dict, *names: str):
    for name in names:
        value = row.get(name)
        if value not in (None, "", "nan"):
            return value
    return None


def _to_date(value) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if text.isdigit():  # epoch en ms ou s
        ts = int(text)
        ts = ts / 1000 if ts > 10_000_000_000 else ts
        return datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat()
    return text[:10]


def _to_float(value) -> float | None:
    try:
        return float(value) if value not in (None, "") else None
    except ValueError:
        return None


def csv_events(path: str):
    """Convertit les colonnes usuelles des CSV Kaggle vers le schéma du topic."""
    with open(path, newline="", encoding="utf-8", errors="replace") as handle:
        for index, row in enumerate(csv.DictReader(handle)):
            title = _first(row, "title", "job_title", "Job Title")
            description = _first(row, "description", "job_description", "job_summary", "Job Description")
            if not title or not description:
                continue
            location = (_first(row, "location", "job_location", "Location") or "").split(",")
            job_id = _first(row, "job_id", "id", "Job Id") or hashlib.md5(f"{title}{index}".encode()).hexdigest()[:12]
            yield {
                "job_id": f"CSV-{job_id}",
                "title": title,
                "company": _first(row, "company_name", "company", "Company"),
                "city": location[0].strip() or None,
                "country": location[-1].strip() if len(location) > 1 else None,
                "contract_type": _first(row, "formatted_work_type", "job_type", "work_type"),
                "experience_level": _first(row, "formatted_experience_level", "job_level", "experience_level"),
                "description": description,
                "posted_date": _to_date(_first(row, "listed_time", "original_listed_time", "posted_date",
                                              "date_posted", "first_seen")),
                "salary_min": _to_float(_first(row, "min_salary", "salary_min")),
                "salary_max": _to_float(_first(row, "max_salary", "salary_max")),
                "source": "kaggle-csv",
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "event_type": "new",
            }


# ----------------------------------------------------------------------- main
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["generate", "csv"], default="generate")
    parser.add_argument("--csv-path", default="/app/data/job_postings.csv")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "offres"))
    parser.add_argument("--backfill", type=int, default=4000, help="offres neuves envoyées rapidement au départ")
    parser.add_argument("--backfill-rate", type=float, default=400, help="messages/s pendant le backfill")
    parser.add_argument("--rate", type=float, default=3, help="messages/s en flux continu (0 = arrêt après backfill)")
    parser.add_argument("--duration", type=int, default=0, help="durée du flux continu en secondes (0 = infini)")
    parser.add_argument("--corrupt-rate", type=float, default=0.005)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    wait_for_kafka(args.bootstrap)
    # Fiabilité de l'envoi :
    #   acks=all            : le broker confirme l'écriture avant que le message soit considéré comme livré
    #   enable.idempotence  : un renvoi automatique après une erreur réseau ne crée pas de doublon
    # Débit : linger.ms regroupe les messages pendant 50 ms au plus, lz4 réduit la taille des lots.
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "enable.idempotence": True,
                         "linger.ms": 50, "compression.type": "lz4"})
    stats = {"sent": 0, "errors": 0}
    rng = random.Random(args.seed + 1)

    def on_delivery(err, _msg):
        if err is not None:
            stats["errors"] += 1
            print(f"[producer] échec d'envoi : {err}", flush=True)

    def send(offer: dict) -> None:
        payload = json.dumps(offer, ensure_ascii=False)
        # Une petite part des messages est tronquée exprès, pour vérifier la mise en quarantaine en Silver.
        if rng.random() < args.corrupt_rate:
            payload = corrupt(payload, rng)
        # Clé = job_id : Kafka place toutes les versions d'une offre dans la même partition.
        # L'ordre n'étant garanti que dans une partition, c'est ce qui conserve l'ordre des mises à jour.
        producer.produce(args.topic, key=str(offer.get("job_id", "")), value=payload.encode("utf-8"),
                         callback=on_delivery)
        producer.poll(0)
        stats["sent"] += 1

    # ----- Mode CSV : rejeu du fichier à --rate messages/s
    if args.mode == "csv":
        print(f"[producer] rejeu du CSV {args.csv_path}", flush=True)
        for offer in csv_events(args.csv_path):
            send(offer)
            if args.rate > 0:
                time.sleep(1 / args.rate)
            if stats["sent"] % 1000 == 0:
                print(f"[producer] {stats['sent']} messages envoyés", flush=True)
        producer.flush()
        print(f"[producer] terminé : {stats}", flush=True)
        return

    # ----- Mode génération
    generator = JobGenerator(seed=args.seed)
    print(f"[producer] backfill de {args.backfill} offres...", flush=True)
    delay = 1 / args.backfill_rate if args.backfill_rate > 0 else 0
    for _ in range(args.backfill):
        offer, _kind = generator.next_event(update_prob=0.05, duplicate_prob=0.02)
        send(offer)
        if delay:
            time.sleep(delay)
        if stats["sent"] % 1000 == 0:
            print(f"[producer] {stats['sent']} messages envoyés", flush=True)
    producer.flush()
    print(f"[producer] backfill terminé : {stats}", flush=True)

    if args.rate <= 0:
        return
    print(f"[producer] flux continu à {args.rate} msg/s", flush=True)
    started = time.time()
    while args.duration == 0 or time.time() - started < args.duration:
        offer, kind = generator.next_event()
        send(offer)
        if stats["sent"] % 50 == 0:
            print(f"[producer] {stats['sent']} messages envoyés (dernier : {kind})", flush=True)
        time.sleep(1 / args.rate)
    producer.flush()
    print(f"[producer] terminé : {stats}", flush=True)


if __name__ == "__main__":
    main()
