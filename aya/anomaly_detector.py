"""Détection d'anomalie : alerte quand la note moyenne d'un produit chute
brutalement entre deux fenêtres.

Les fenêtres de Hiba glissent toutes les 10 min et durent 1 h : deux fenêtres
consécutives partagent 5/6 de leurs avis. On compare donc une fenêtre avec la
fenêtre d'il y a 1 h (aucun avis en commun), comme le conseille son README.

Lancement :  python anomaly_detector.py
"""
import argparse
import json
from datetime import datetime, timedelta

from confluent_kafka import Consumer, Producer

from config import BOOTSTRAP, T_ALERTS, T_RATINGS

ECART = timedelta(hours=1)


def parse_dt(valeur: str) -> datetime:
    """'2023-09-10 01:00:00.000' ou '2023-09-10T01:00:00' -> datetime."""
    return datetime.strptime(valeur.replace("T", " ")[:19], "%Y-%m-%d %H:%M:%S")


class Detecteur:
    def __init__(self, seuil_chute: float = 1.0, min_avis: int = 2):
        self.seuil_chute = seuil_chute
        self.min_avis = min_avis
        self.historique = {}  # parent_asin -> {window_start: (note, nb_avis)}

    def traiter(self, ligne: dict):
        """Reçoit une ligne de ratings_agg, renvoie une alerte (dict) ou None."""
        if ligne.get("type_agg") != "fenetre_1h":
            return None
        if ligne.get("note_moyenne") is None or not ligne.get("window_start"):
            return None

        produit = ligne["parent_asin"]
        debut = parse_dt(ligne["window_start"])
        note = float(ligne["note_moyenne"])
        nb = int(ligne["nb_avis"])

        fenetres = self.historique.setdefault(produit, {})
        precedente = fenetres.get(debut - ECART)
        fenetres[debut] = (note, nb)

        # On ne garde que les 3 dernières heures pour limiter la mémoire
        for d in [d for d in fenetres if d < debut - 3 * ECART]:
            del fenetres[d]

        if precedente is None:
            return None
        note_prec, nb_prec = precedente
        if nb < self.min_avis or nb_prec < self.min_avis:
            return None

        chute = note_prec - note
        if chute > self.seuil_chute:
            return {
                "parent_asin": produit,
                "window_start": debut.strftime("%Y-%m-%d %H:%M:%S"),
                "window_start_precedente": (debut - ECART).strftime("%Y-%m-%d %H:%M:%S"),
                "note_precedente": round(note_prec, 2),
                "note_actuelle": round(note, 2),
                "chute": round(chute, 2),
                "nb_avis_precedent": nb_prec,
                "nb_avis_actuel": nb,
            }
        return None


def main():
    parser = argparse.ArgumentParser(description="Détection de chutes de note")
    parser.add_argument("--seuil", type=float, default=1.0,
                        help="baisse minimale (en points) pour déclencher une alerte")
    parser.add_argument("--min-avis", type=int, default=2,
                        help="nombre minimal d'avis dans chacune des deux fenêtres")
    parser.add_argument("--group", default="anomaly-detector")
    args = parser.parse_args()

    detecteur = Detecteur(args.seuil, args.min_avis)
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([T_RATINGS])
    producer = Producer({"bootstrap.servers": BOOTSTRAP})

    nb_alertes = 0
    print(f"Lecture de {T_RATINGS} -> alertes dans {T_ALERTS} "
          f"(chute > {args.seuil}, min {args.min_avis} avis). Ctrl+C pour arrêter.")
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
                alerte = detecteur.traiter(json.loads(msg.value()))
            except (ValueError, KeyError, TypeError) as e:
                print("Message ignoré :", e)
                continue
            if alerte:
                nb_alertes += 1
                producer.produce(T_ALERTS, key=alerte["parent_asin"].encode("utf-8"),
                                 value=json.dumps(alerte).encode("utf-8"))
                producer.poll(0)
                print("ALERTE", alerte, flush=True)
    except KeyboardInterrupt:
        print("\nArrêt demandé.")
    finally:
        producer.flush(10)
        consumer.close()
        print(f"Total : {nb_alertes} alertes")


if __name__ == "__main__":
    main()