"""Lit reviews_raw, calcule le sentiment du texte avec VADER et publie
le résultat dans reviews_sentiment.

Lancement :  python sentiment_consumer.py
"""
import argparse
import json

from confluent_kafka import Consumer, Producer
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from config import BOOTSTRAP, T_RAW, T_TEXT_SENTIMENT

analyzer = SentimentIntensityAnalyzer()


def sentiment_label(compound: float) -> str:
    """Seuils standards de VADER."""
    if compound >= 0.05:
        return "positif"
    if compound <= -0.05:
        return "negatif"
    return "neutre"


def detect_incoherence(rating: int, compound: float, seuil: float):
    """5 étoiles avec texte négatif, ou 1 étoile avec texte positif."""
    if rating == 5 and compound <= -seuil:
        return "5_etoiles_texte_negatif"
    if rating == 1 and compound >= seuil:
        return "1_etoile_texte_positif"
    return None


def analyse(review: dict, seuil: float = 0.3) -> dict:
    titre = review.get("title") or ""
    texte = review.get("text") or ""
    contenu = ". ".join(p.strip() for p in (titre, texte) if p and p.strip())
    compound = analyzer.polarity_scores(contenu)["compound"]
    rating = int(review["rating"])
    return {
        "parent_asin": review["parent_asin"],
        "rating": rating,
        "timestamp": review.get("timestamp"),
        "compound": round(compound, 4),
        "sentiment_texte": sentiment_label(compound),
        "incoherence": detect_incoherence(rating, compound, seuil),
        "extrait": contenu[:160],
    }


def main():
    parser = argparse.ArgumentParser(description="Sentiment VADER sur reviews_raw")
    parser.add_argument("--group", default="sentiment-vader",
                        help="group.id Kafka (changer pour tout relire depuis le début)")
    parser.add_argument("--seuil", type=float, default=0.3,
                        help="|compound| minimal pour parler d'incohérence")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([T_RAW])
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50})

    n = 0
    print(f"Lecture de {T_RAW} -> écriture dans {T_TEXT_SENTIMENT} (Ctrl+C pour arrêter)")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                producer.poll(0)
                continue
            if msg.error():
                print("Erreur Kafka :", msg.error())
                continue
            try:
                out = analyse(json.loads(msg.value()), args.seuil)
            except (ValueError, KeyError, TypeError) as e:
                print("Message ignoré :", e)
                continue

            while True:
                try:
                    producer.produce(
                        T_TEXT_SENTIMENT,
                        key=out["parent_asin"].encode("utf-8"),
                        value=json.dumps(out, ensure_ascii=False).encode("utf-8"),
                    )
                    break
                except BufferError:
                    producer.poll(0.1)
            producer.poll(0)

            n += 1
            if n % 1000 == 0:
                print(f"{n} avis analysés", flush=True)
    except KeyboardInterrupt:
        print("\nArrêt demandé.")
    finally:
        producer.flush(10)
        consumer.close()
        print(f"Total : {n} avis analysés")


if __name__ == "__main__":
    main()