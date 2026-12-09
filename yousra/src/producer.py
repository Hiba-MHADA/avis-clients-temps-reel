# Producer Kafka - Rejeu des avis clients en temps réel

# 1. Importation des bibliothèques

import json
import time
import argparse
from pathlib import Path
from datetime import datetime, timezone
from confluent_kafka import Producer


# 2. Configuration des paramètres de rejeu

parser = argparse.ArgumentParser(
    description="Rejeu des avis clients vers Kafka"
)

parser.add_argument(
    "--rate", type=float, default=10,
    help="Nombre de messages par seconde"
)

parser.add_argument(
    "--limit", type=int, default=0,
    help="Nombre maximal d'avis (0 = tous)"
)

parser.add_argument(
    "--topic", type=str, default="reviews_raw",
    help="Nom du topic Kafka"
)

parser.add_argument(
    "--time-mode",
    choices=["historical", "simulated"],
    default="historical",
    help="Mode de rejeu temporel"
)

parser.add_argument(
    "--event-step-ms", type=int, default=5000,
    help="Intervalle entre événements simulés en millisecondes"
)

args = parser.parse_args()

if args.rate <= 0 or args.limit < 0:
    parser.error("Rate doit être positif et limit >= 0")

if args.event_step_ms <= 0:
    parser.error("Event-step-ms doit être positif")


# 3. Configuration du fichier et du topic

DATA_PATH = (
    Path(__file__).resolve().parent.parent
    / "data" / "processed" / "reviews_clean.jsonl"
)

TOPIC = args.topic


# 4. Configuration du temps simulé

simulation_start = datetime(
    2023, 9, 10, tzinfo=timezone.utc
)

simulation_start_ms = int(
    simulation_start.timestamp() * 1000
)


# 5. Configuration du producer Kafka

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "reviews-producer",
    "acks": "all",
    "enable.idempotence": True,
    "message.timeout.ms": 30000
})


# 6. Confirmation de livraison des messages

delivered = 0
failed = 0

def delivery_report(err, msg):
    global delivered, failed

    if err is not None:
        failed += 1
        print(f"Erreur de livraison : {err}")
    else:
        delivered += 1


# 7. Initialisation du rejeu

count = 0
start_time = time.monotonic()

print("=== Démarrage du producer Kafka ===")
print(f"Topic : {TOPIC}")
print(f"Vitesse : {args.rate} messages/seconde")
print(f"Mode temporel : {args.time_mode}")
print(f"Fichier : {DATA_PATH.name}")
print("-------------------------------------")


# 8. Lecture et envoi progressif des avis

try:
    with open(DATA_PATH, "r", encoding="utf-8") as file:

        for line in file:

            if args.limit > 0 and count >= args.limit:
                break

            review = json.loads(line)

            # Simulation temporelle
            if args.time_mode == "simulated":

                # Conservation du timestamp original
                review["original_timestamp"] = review["timestamp"]

                # Génération du timestamp simulé
                review["timestamp"] = (
                    simulation_start_ms
                    + count * args.event_step_ms
                )

            # Identifiant du produit comme clé Kafka
            key = review["parent_asin"]

            # Conversion en message JSON
            value = json.dumps(
                review, ensure_ascii=False
            )

            # Envoi vers Kafka
            while True:
                try:
                    producer.produce(
                        topic=TOPIC,
                        key=key.encode("utf-8"),
                        value=value.encode("utf-8"),
                        callback=delivery_report
                    )
                    break

                except BufferError:
                    producer.poll(0.1)

            producer.poll(0)

            count += 1

            if count % 100 == 0:
                print(f"{count} messages soumis")

            # Respect de la vitesse de rejeu
            time.sleep(1 / args.rate)

except KeyboardInterrupt:
    print("\nRejeu arrêté par l'utilisateur.")

finally:

    # 9. Attente de la livraison des messages

    pending = producer.flush(35)

    # 10. Affichage du bilan final

    duration = time.monotonic() - start_time

    print("\n=== Bilan du rejeu ===")
    print(f"Mode temporel : {args.time_mode}")
    print(f"Messages soumis : {count}")
    print(f"Messages livrés : {delivered}")
    print(f"Messages en échec : {failed}")
    print(f"Messages en attente : {pending}")
    print(f"Durée : {duration:.2f} secondes")

    if duration > 0:
        print(
            f"Débit réel : "
            f"{delivered / duration:.2f} messages/s"
        )

if failed > 0 or pending > 0:
    raise SystemExit(1)