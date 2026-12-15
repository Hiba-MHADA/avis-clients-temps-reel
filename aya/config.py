"""Configuration commune aux scripts du Membre 3."""
import os

# Kafka vu depuis la machine hôte (listener EXTERNAL du docker-compose de Yousra)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

T_RAW = "reviews_raw"                  # Yousra
T_RATINGS = "ratings_agg"              # Hiba
T_SENTIMENT_AGG = "sentiment_agg"      # Hiba (proportions pos/neutre/neg)
T_TEXT_SENTIMENT = "reviews_sentiment" # Aya : sentiment VADER du texte
T_ALERTS = "rating_alerts"             # Aya : alertes d'anomalie