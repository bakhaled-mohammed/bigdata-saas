#!/usr/bin/env python3
# producer.py - REMPLAÇANT de test (le producer officiel de l'enseignant prime pour le rendu)
import argparse
import itertools
import json
import random
import time
from collections import deque
from datetime import datetime, timedelta, timezone

TS_FMT = "%Y-%m-%dT%H:%M:%SZ"

CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
    "Fes": (34.0181, -5.0078),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "tajine"]
PATHS = [
    ["CREATED", "PICKED_UP", "DELIVERED"],
    ["CREATED", "PICKED_UP", "DELIVERED"],
    ["CREATED", "PICKED_UP", "DELIVERED"],
    ["CREATED", "CANCELLED"],
]
order_counter = itertools.count(1)


def make_restaurants(n=200):
    rows = []
    for i in range(1, n + 1):
        city = random.choice(list(CITIES))
        lat, lon = CITIES[city]
        rows.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"Restaurant {i:03d}",
            "city": city,
            "category": random.choice(CATEGORIES),
            "latitude": round(lat + random.uniform(-0.03, 0.03), 6),
            "longitude": round(lon + random.uniform(-0.03, 0.03), 6),
        })
    return rows


def build_order_events(restaurants, start):
    r = random.choice(restaurants)
    city = r["city"]
    n = next(order_counter)
    base = {
        "order_id": f"ORD-{n:07d}",
        "restaurant_id": r["restaurant_id"],
        "customer_id": f"C-{random.randint(1, 20000):05d}",
        "city": city,
        "amount_mad": round(random.uniform(30, 400), 2),
        "items_count": random.randint(1, 6),
        "distance_km": round(random.uniform(0.5, 12), 1),
        "courier_id": f"L-{city[:3].upper()}-{random.randint(1, 30):02d}",
    }
    events, t = [], start
    for status in random.choice(PATHS):
        t += timedelta(minutes=random.randint(1, 15))
        events.append({**base, "status": status, "event_time": t.strftime(TS_FMT)})
    return events


def add_noise(ev):
    """Renvoie la liste des événements à émettre : 5 % en retard, 2 % doublons."""
    if random.random() < 0.05:  # en retard jusqu'à 15 min
        t = datetime.strptime(ev["event_time"], TS_FMT) - timedelta(minutes=random.randint(1, 15))
        ev = {**ev, "event_time": t.strftime(TS_FMT)}
    out = [ev]
    if random.random() < 0.02:  # doublon : même order_id et même status
        out.append(dict(ev))
    return out


def run_file(args, restaurants):
    start = datetime(2026, 11, 15, 8, 0, 0)
    count = 0
    with open(args.out, "w", encoding="utf-8") as f:
        for _ in range(args.n):  # args.n = nombre de commandes
            for ev in build_order_events(restaurants, start):
                for e in add_noise(ev):
                    f.write(json.dumps(e, ensure_ascii=False) + "\n")
                    count += 1
            start += timedelta(seconds=random.randint(5, 60))
    print(f"{count} lignes écrites dans {args.out}")


def run_kafka(args, restaurants):
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    queue = deque()
    sent = 0
    print(f"Envoi vers le topic '{args.topic}' à {args.rate} événements/s. Ctrl+C pour arrêter.")
    try:
        while True:
            if not queue:
                now = datetime.now(timezone.utc).replace(tzinfo=None)
                for _ in range(10):
                    queue.extend(build_order_events(restaurants, now))
            ev = queue.popleft()
            for e in add_noise(ev):
                producer.send(args.topic, key=e["order_id"], value=e)
                sent += 1
            if sent % 100 == 0 and sent > 0:
                print(f"{sent} messages envoyés")
            time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Arrêt. Total envoyé : {sent}")


def main():
    p = argparse.ArgumentParser(description="Générateur de commandes (test)")
    p.add_argument("--mode", choices=["file", "kafka", "restaurants"], required=True)
    p.add_argument("--n", type=int, default=50000, help="nombre de commandes (mode file)")
    p.add_argument("--rate", type=float, default=20, help="événements par seconde (mode kafka)")
    p.add_argument("--broker", default="kafka:9092")
    p.add_argument("--topic", default="orders")
    p.add_argument("--out", default="orders_history.jsonl")
    args = p.parse_args()

    random.seed(42)  # le référentiel restaurants est identique à chaque exécution
    restaurants = make_restaurants()

    if args.mode == "restaurants":
        with open("restaurants.json", "w", encoding="utf-8") as f:
            for r in restaurants:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
        print("restaurants.json créé (200 lignes)")
    elif args.mode == "file":
        run_file(args, restaurants)
    else:
        run_kafka(args, restaurants)


if __name__ == "__main__":
    main()