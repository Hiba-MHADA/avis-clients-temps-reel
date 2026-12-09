# Consumer Kafka - Test de réception des avis clients

# 1. Importation des bibliothèques

import json
import time
import argparse
from uuid import uuid4
from confluent_kafka import Consumer


# 2. Paramètres du test

parser = argparse.ArgumentParser()

parser.add_argument(
    "--limit", type=int, default=100,
    help="Nombre de messages à lire"
)

parser.add_argument(
    "--topic", type=str, default="reviews_raw",
    help="Nom du topic Kafka à consommer"
)

args = parser.parse_args()

if args.limit <= 0:
    parser.error("Limit doit être strictement positif")


# 3. Configuration du consumer Kafka

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": f"reviews-test-{uuid4()}",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe([args.topic])


# 4. Initialisation des compteurs

count = 0
invalid_messages = 0
key_errors = 0
order_errors = 0

partition_counts = {0: 0, 1: 0, 2: 0}
last_timestamps = {}

required_fields = {
    "parent_asin",
    "rating",
    "title",
    "text",
    "timestamp",
    "verified_purchase"
}

last_received = time.monotonic()

print("=== Démarrage du consumer Kafka ===")
print(f"Topic : {args.topic}")
print("En attente des messages...\n")


# 5. Réception et vérification des messages

try:
    while count < args.limit:

        msg = consumer.poll(1.0)

        if msg is None:
            if time.monotonic() - last_received > 30:
                print("Aucun nouveau message depuis 30 secondes.")
                break
            continue

        if msg.error():
            print(f"Erreur Kafka : {msg.error()}")
            break

        last_received = time.monotonic()
        count += 1

        partition = msg.partition()
        offset = msg.offset()

        partition_counts[partition] = (
            partition_counts.get(partition, 0) + 1
        )

        # Vérification du format JSON
        try:
            review = json.loads(msg.value())

            if not isinstance(review, dict):
                invalid_messages += 1
                continue

            if not required_fields.issubset(review):
                invalid_messages += 1
                continue

            if type(review["timestamp"]) is not int:
                invalid_messages += 1
                continue

            if type(review["rating"]) is not int:
                invalid_messages += 1
                continue

            if review["rating"] not in [1, 2, 3, 4, 5]:
                invalid_messages += 1
                continue

            if not isinstance(review["parent_asin"], str):
                invalid_messages += 1
                continue

            if not review["parent_asin"].strip():
                invalid_messages += 1
                continue

            if not isinstance(review["text"], str):
                invalid_messages += 1
                continue

            if not review["text"].strip():
                invalid_messages += 1
                continue

            if not isinstance(review["title"], str):
                invalid_messages += 1
                continue

            if type(review["verified_purchase"]) is not bool:
                invalid_messages += 1
                continue

        except (ValueError, TypeError):
            invalid_messages += 1
            continue

        # Vérification de la clé Kafka
        key = msg.key()

        if key != review["parent_asin"].encode("utf-8"):
            key_errors += 1

        # Vérification de l'ordre chronologique
        timestamp = review["timestamp"]

        if partition in last_timestamps:
            if timestamp < last_timestamps[partition]:
                order_errors += 1

        last_timestamps[partition] = timestamp

        # Affichage des cinq premiers messages
        if count <= 5:
            print(f"Message {count}")
            print(f"Partition : {partition}")
            print(f"Offset : {offset}")
            print(f"Produit : {review['parent_asin']}")
            print(f"Note : {review['rating']}")
            print(f"Timestamp : {timestamp}")
            print("-" * 40)

except KeyboardInterrupt:
    print("\nConsumer arrêté par l'utilisateur.")

finally:
    consumer.close()


# 6. Bilan final du test

print("\n=== Bilan de réception ===")

print(f"Messages reçus : {count}")
print(f"Messages invalides : {invalid_messages}")
print(f"Erreurs de clé : {key_errors}")
print(f"Erreurs d'ordre : {order_errors}")

print("\nRépartition par partition :")

for partition, total in sorted(partition_counts.items()):
    print(f"Partition {partition} : {total} messages")


# 7. Validation du test

test_success = (
    count == args.limit
    and invalid_messages == 0
    and key_errors == 0
    and order_errors == 0
)

if test_success:
    print("\nTEST REUSSI")
else:
    print("\nTEST NON VALIDE")
    raise SystemExit(1)