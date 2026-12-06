#!/usr/bin/env python3
"""
producer.py - Générateur d'événements de commandes pour FastFood.ma.

Deux modes :
  * file  : écrit un historique JSONL (une ligne = un événement) destiné à la
            couche Bronze / au traitement batch des Parties 2 et 3.
  * kafka : publie les événements en continu dans le topic Kafka `orders`
            (Parties 5 et 6).

Le générateur simule volontairement des cas réels :
  * ~5 % d'événements "en retard" (event_time décalé jusqu'à 15 min dans le passé) ;
  * ~2 % de doublons (même order_id + même status émis deux fois).

Exemples :
    # 50 000 commandes -> data/orders_history.jsonl
    python producer.py --mode file --n 50000

    # flux temps réel, 20 événements/s
    python producer.py --mode kafka --rate 20

    # flux limité à 60 secondes (pratique pour les tests)
    python producer.py --mode kafka --rate 20 --duration 60
"""
from __future__ import annotations

import argparse
import json
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Référentiels
# ---------------------------------------------------------------------------
CITIES = {
    "Casablanca": {"lat": 33.5731, "lon": -7.5898, "prefix": "CAS", "weight": 0.40},
    "Rabat":      {"lat": 34.0209, "lon": -6.8416, "prefix": "RAB", "weight": 0.20},
    "Marrakech":  {"lat": 31.6295, "lon": -7.9811, "prefix": "MAR", "weight": 0.20},
    "Tanger":     {"lat": 35.7595, "lon": -5.8340, "prefix": "TAN", "weight": 0.20},
}
CITY_NAMES = list(CITIES.keys())
CITY_WEIGHTS = [CITIES[c]["weight"] for c in CITY_NAMES]

STATUSES = ("CREATED", "PICKED_UP", "DELIVERED", "CANCELLED")
DEFAULT_RESTAURANTS = (
    Path(__file__).resolve().parent / "data" / "restaurants.json"
)

# Bornes réalistes
AMOUNT_RANGE = (35.0, 420.0)
ITEMS_RANGE = (1, 8)
DISTANCE_RANGE = (0.4, 12.0)
N_CUSTOMERS = 10_000
N_COURIERS_PER_CITY = 40

# Probabilités métier
P_CANCEL = 0.12          # 12 % des commandes annulées
P_CANCEL_AFTER_PICKUP = 0.35  # parmi les annulées, 35 % après prise en charge
P_LATE = 0.05            # 5 % d'événements en retard
P_DUPLICATE = 0.02       # 2 % de doublons
MAX_DELAY_MIN = 15       # retard max (minutes)


# ---------------------------------------------------------------------------
# Utilitaires
# ---------------------------------------------------------------------------
def load_restaurants(path: str | Path) -> list[dict]:
    path = Path(path)
    if not path.exists():
        # Repli : on régénère le référentiel en mémoire (même graine que le script)
        sys.path.insert(0, str(Path(__file__).resolve().parent / "scripts"))
        from generate_restaurants import build_restaurants  # type: ignore
        return build_restaurants(200)
    rows = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def iso_z(dt: datetime) -> str:
    """Formate un datetime UTC au format ISO-8601 avec suffixe Z."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def random_city(rng: random.Random) -> str:
    return rng.choices(CITY_NAMES, weights=CITY_WEIGHTS, k=1)[0]


def make_order(rng: random.Random, restaurants_by_city: dict[str, list[dict]],
               order_seq: int, created_at: datetime) -> dict:
    """Construit une commande + l'ensemble de ses événements de cycle de vie."""
    city = random_city(rng)
    restaurant = rng.choice(restaurants_by_city[city])
    customer_id = f"C-{rng.randint(1, N_CUSTOMERS):05d}"
    courier_id = f"L-{CITIES[city]['prefix']}-{rng.randint(1, N_COURIERS_PER_CITY):02d}"
    amount = round(rng.uniform(*AMOUNT_RANGE), 2)
    items = rng.randint(*ITEMS_RANGE)
    distance = round(rng.uniform(*DISTANCE_RANGE), 1)
    order_id = f"ORD-{order_seq:07d}"

    base = {
        "order_id": order_id,
        "restaurant_id": restaurant["restaurant_id"],
        "customer_id": customer_id,
        "city": city,
        "amount_mad": amount,
        "items_count": items,
        "distance_km": distance,
        "courier_id": courier_id,
    }

    def ev(status: str, ts: datetime) -> dict:
        row = dict(base)
        row["status"] = status
        row["event_time"] = iso_z(ts)
        return row

    events = [ev("CREATED", created_at)]

    cancelled = rng.random() < P_CANCEL
    if cancelled:
        if rng.random() < P_CANCEL_AFTER_PICKUP:
            pick = created_at + timedelta(minutes=rng.uniform(2, 8))
            events.append(ev("PICKED_UP", pick))
            events.append(ev("CANCELLED", pick + timedelta(minutes=rng.uniform(1, 10))))
        else:
            events.append(ev("CANCELLED", created_at + timedelta(minutes=rng.uniform(1, 10))))
    else:
        pick = created_at + timedelta(minutes=rng.uniform(2, 8))
        delivered = pick + timedelta(minutes=rng.uniform(10, 35))
        events.append(ev("PICKED_UP", pick))
        events.append(ev("DELIVERED", delivered))

    return {"order": base, "events": events}


# ---------------------------------------------------------------------------
# Mode fichier
# ---------------------------------------------------------------------------
def run_file(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed)
    restaurants = load_restaurants(args.restaurants)
    by_city: dict[str, list[dict]] = {c: [] for c in CITY_NAMES}
    for r in restaurants:
        by_city.setdefault(r["city"], []).append(r)
    for c in by_city:
        if not by_city[c]:
            by_city[c] = restaurants  # filet de sécurité

    start = datetime.now(timezone.utc) - timedelta(hours=args.hours)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    n_events = 0
    n_dup = 0
    n_late = 0
    cursor = start

    with out.open("w", encoding="utf-8") as fh:
        for i in range(1, args.n + 1):
            # Inter-arrivée des commandes : 0 à 30 s
            cursor = cursor + timedelta(seconds=rng.uniform(0.0, 30.0))
            order = make_order(rng, by_city, i, cursor)
            for event in order["events"]:
                # 5 % d'événements en retard
                if rng.random() < P_LATE:
                    shift = timedelta(minutes=rng.uniform(1, MAX_DELAY_MIN))
                    ts = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(
                        tzinfo=timezone.utc
                    ) - shift
                    event = dict(event, event_time=iso_z(ts))
                    n_late += 1

                fh.write(json.dumps(event, ensure_ascii=False) + "\n")
                n_events += 1

                # 2 % de doublons (même order_id + même status)
                if rng.random() < P_DUPLICATE:
                    fh.write(json.dumps(event, ensure_ascii=False) + "\n")
                    n_events += 1
                    n_dup += 1

    print(f"[file] {args.n} commandes -> {n_events} événements "
          f"({n_late} en retard, {n_dup} doublons)")
    print(f"[file] fichier écrit : {out.resolve()}")


# ---------------------------------------------------------------------------
# Mode Kafka
# ---------------------------------------------------------------------------
class _ActiveOrder:
    __slots__ = ("order", "state")

    def __init__(self, order: dict):
        self.order = order
        self.state = "CREATED"


def run_kafka(args: argparse.Namespace) -> None:
    from kafka import KafkaProducer  # import tardif : inutile en mode fichier

    rng = random.Random(args.seed)
    restaurants = load_restaurants(args.restaurants)
    by_city: dict[str, list[dict]] = {c: [] for c in CITY_NAMES}
    for r in restaurants:
        by_city.setdefault(r["city"], []).append(r)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        linger_ms=5,
        acks="all",
    )

    running = {"flag": True}

    def _stop(*_):
        running["flag"] = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    print(f"[kafka] topic={args.topic} brokers={args.bootstrap_servers} "
          f"rate={args.rate}/s duration={args.duration or 'illimitée'}s")
    print("[kafka] Ctrl+C pour arrêter.")

    active: list[_ActiveOrder] = []
    seq = 0
    sent = 0
    late = 0
    dup = 0
    started = time.time()
    tick = 1.0 / max(args.rate, 1)

    def send(event: dict) -> None:
        nonlocal sent, dup, late
        # 5 % en retard : event_time reculé jusqu'à 15 min
        if rng.random() < P_LATE:
            ts = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=timezone.utc
            ) - timedelta(minutes=rng.uniform(1, MAX_DELAY_MIN))
            event = dict(event, event_time=iso_z(ts))
            late += 1
        producer.send(args.topic, key=event["order_id"], value=event)
        sent += 1
        # 2 % de doublons
        if rng.random() < P_DUPLICATE:
            producer.send(args.topic, key=event["order_id"], value=event)
            sent += 1
            dup += 1

    def event_for(order: dict, status: str) -> dict:
        return dict(order, status=status, event_time=iso_z(datetime.now(timezone.utc)))

    try:
        while running["flag"]:
            loop_start = time.time()

            # Créer de nouvelles commandes pour alimenter le flux
            if len(active) < max(20, args.rate) and (not active or rng.random() < 0.35):
                seq += 1
                created = make_order(rng, by_city, seq, datetime.now(timezone.utc))
                order = created["order"]
                active.append(_ActiveOrder(order))
                send(event_for(order, "CREATED"))

            # Faire avancer une commande active
            elif active:
                idx = rng.randrange(len(active))
                ao = active[idx]
                if ao.state == "CREATED":
                    if rng.random() < P_CANCEL:
                        send(event_for(ao.order, "CANCELLED"))
                        active.pop(idx)
                    elif rng.random() < 0.5:
                        send(event_for(ao.order, "PICKED_UP"))
                        ao.state = "PICKED_UP"
                elif ao.state == "PICKED_UP":
                    if rng.random() < P_CANCEL_AFTER_PICKUP * 0.3:
                        send(event_for(ao.order, "CANCELLED"))
                    else:
                        send(event_for(ao.order, "DELIVERED"))
                    active.pop(idx)
            else:
                time.sleep(tick)

            # Respecter le débit cible
            elapsed = time.time() - loop_start
            if elapsed < tick:
                time.sleep(tick - elapsed)

            if args.duration and (time.time() - started) >= args.duration:
                break

            if sent and sent % 200 == 0:
                print(f"[kafka] {sent} événements envoyés "
                      f"({late} en retard, {dup} doublons), "
                      f"{len(active)} commandes actives")
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        print(f"[kafka] terminé : {sent} événements envoyés "
              f"({late} en retard, {dup} doublons)")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Générateur de commandes FastFood.ma")
    p.add_argument("--mode", choices=["file", "kafka"], default="file")
    p.add_argument("--n", type=int, default=50_000,
                   help="mode file : nombre de commandes à générer")
    p.add_argument("--rate", type=float, default=20.0,
                   help="mode kafka : événements par seconde")
    p.add_argument("--duration", type=int, default=0,
                   help="mode kafka : durée en secondes (0 = illimitée)")
    p.add_argument("--bootstrap-servers", default="kafka:29092")
    p.add_argument("--topic", default="orders")
    p.add_argument("--out", default=str(Path(__file__).resolve().parent / "data" / "orders_history.jsonl"))
    p.add_argument("--restaurants",
                   default=str(Path(__file__).resolve().parent / "data" / "restaurants.json"))
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--hours", type=float, default=6.0,
                   help="mode file : étalement de l'historique (heures)")
    return p


def main() -> None:
    args = build_parser().parse_args()
    if args.mode == "file":
        run_file(args)
    else:
        run_kafka(args)


if __name__ == "__main__":
    main()
