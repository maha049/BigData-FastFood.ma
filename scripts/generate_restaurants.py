#!/usr/bin/env python3
"""
Génère le référentiel statique `restaurants.json` (200 lignes) utilisé par le
projet FastFood.ma.

Le fichier contient : restaurant_id, name, city, category, latitude, longitude.

Usage :
    python scripts/generate_restaurants.py
    python scripts/generate_restaurants.py --out data/restaurants.json --n 200
"""
from __future__ import annotations

import argparse
import json
import random
from pathlib import Path

CITIES = {
    "Casablanca": {"lat": 33.5731, "lon": -7.5898, "weight": 0.40},
    "Rabat":      {"lat": 34.0209, "lon": -6.8416, "weight": 0.20},
    "Marrakech":  {"lat": 31.6295, "lon": -7.9811, "weight": 0.20},
    "Tanger":     {"lat": 35.7595, "lon": -5.8340, "weight": 0.20},
}

CATEGORIES = [
    "pizza", "tacos", "sushi", "marocain",
    "burger", "salade", "poulet", "asiatique",
]

BRANDS = {
    "pizza":     ["Pizza Roma", "Pizza Hut", "Domino's", "Bella Napoli", "Pizza Factory"],
    "tacos":     ["Tacos de Lyon", "O'Tacos", "Tacos Avenue", "Le Tacosier", "Tacos King"],
    "sushi":     ["Sushi Shop", "Edo Sushi", "Mikado", "Sakura", "Tokyo Sushi"],
    "marocain":  ["Dar Tajine", "Riad Marrakchi", "La Mounia", "Chez Fatima", "Le Riad"],
    "burger":    ["Burger King", "McDonald's", "Five Guys", "Le Camion Burger", "Big Burger"],
    "salade":    ["Salad Bar", "Green & Co", "Veggie Corner", "Fresh Salade", "Le Comptoir Vert"],
    "poulet":    ["KFC", "Poulet Braisé", "Chicken Spot", "Le Coq Doré", "Poulet Plus"],
    "asiatique": ["Wok To Walk", "Le Mandarin", "Asia Garden", "Panda Express", "Dragon d'Or"],
}


def build_restaurants(n: int, seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    cities = list(CITIES.keys())
    weights = [CITIES[c]["weight"] for c in cities]

    # Répartition déterministe de l'offre de restaurants proportionnelle à la
    # demande des villes (40 / 20 / 20 / 20 pour n = 200). Sans cela, un tirage
    # aléatoire peut concentrer l'offre dans une seule ville et fausser le
    # classement des restaurants par volume de commandes.
    quotas = [int(round(n * w)) for w in weights]
    quotas[-1] += n - sum(quotas)
    city_pool = [city for city, quota in zip(cities, quotas) for _ in range(quota)]
    rng.shuffle(city_pool)

    restaurants: list[dict] = []
    for i, city in enumerate(city_pool, start=1):
        category = rng.choice(CATEGORIES)
        brand = rng.choice(BRANDS[category])
        # Coordonnées : centre-ville + bruit ~ +/- 0.08 degré (~8 km)
        lat = round(CITIES[city]["lat"] + rng.uniform(-0.08, 0.08), 6)
        lon = round(CITIES[city]["lon"] + rng.uniform(-0.10, 0.10), 6)
        restaurants.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"{brand} {city} #{i:03d}",
            "city": city,
            "category": category,
            "latitude": lat,
            "longitude": lon,
        })
    return restaurants


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère restaurants.json")
    parser.add_argument("--n", type=int, default=200, help="nombre de restaurants")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--out",
        default=str(Path(__file__).resolve().parent.parent / "data" / "restaurants.json"),
    )
    args = parser.parse_args()

    data = build_restaurants(args.n, args.seed)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as fh:
        for row in data:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"{len(data)} restaurants écrits dans {out}")


if __name__ == "__main__":
    main()
