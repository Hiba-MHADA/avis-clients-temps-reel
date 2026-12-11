"""
verif_pandas.py : vérification "à la main" des résultats Flink avec pandas
Membre 2 (Hiba) : traitement de flux

Principe :
  1. On relit les avis du topic source (ceux que Flink a reçus, avec leurs timestamps).
  2. On recalcule avec pandas : fenêtres glissantes 1 h / 10 min, moyenne cumulée,
     Top 5 (min. 3 avis), proportions positif / neutre / négatif.
  3. On relit les topics ratings_agg et sentiment_agg produits par Flink.
  4. On compare ligne par ligne, dans les deux sens (lignes manquantes ET lignes en trop).

Le watermark de Flink est calculé par partition Kafka, puis on garde le plus petit :
watermark = (plus petit des timestamps max des partitions) - 10 min.
Seules les fenêtres déjà fermées par ce watermark sont comparées.

Usage (depuis le dossier yousra) :
  python ..\\hiba\\verification\\verif_pandas.py --source-topic reviews_raw
"""

import argparse
import json
import time
import uuid

import pandas as pd
from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING

TAILLE_FENETRE = 60 * 60 * 1000   # 1 h en ms
PAS_FENETRE = 10 * 60 * 1000      # 10 min en ms
RETARD = 10 * 60 * 1000           # watermark : 10 min
TOP_N = 5
MIN_AVIS_TOP = 3
TOLERANCE = 0.006                 # écarts d'arrondi (ex. 3,985 -> 3,98 ou 3,99)


def lire_topic(topic, bootstrap, delai_max=60):
    """Lit tout le topic depuis le début et renvoie la liste des messages JSON.
    Chaque message reçoit une clé "_partition" (numéro de la partition Kafka).
    On demande d'abord à Kafka combien de messages le topic contient,
    puis on lit jusqu'à les avoir tous (plus fiable qu'un simple temps d'attente)."""
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"verif-hiba-{uuid.uuid4()}",
        "enable.auto.commit": False,
    })
    meta = consumer.list_topics(topic, timeout=15)
    if topic not in meta.topics or meta.topics[topic].error is not None:
        print(f"  ATTENTION : le topic {topic} n'existe pas")
        consumer.close()
        return []

    partitions = [TopicPartition(topic, p, OFFSET_BEGINNING)
                  for p in meta.topics[topic].partitions]
    consumer.assign(partitions)

    attendu = 0
    for tp in partitions:
        bas, haut = consumer.get_watermark_offsets(tp, timeout=15)
        attendu += haut - bas

    messages = []
    debut = time.time()
    while len(messages) < attendu and time.time() - debut < delai_max:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        m = json.loads(msg.value())
        m["_partition"] = msg.partition()
        messages.append(m)
    consumer.close()

    if len(messages) < attendu:
        print(f"  ATTENTION : {topic} : {len(messages)} messages lus sur {attendu}")
    return messages


def ms_vers_texte(ms):
    """Convertit des millisecondes en texte au format écrit par Flink (UTC)."""
    return pd.to_datetime(ms, unit="ms").strftime("%Y-%m-%d %H:%M:%S")


def calculer_attendu(avis):
    """Recalcule avec pandas tout ce que Flink doit produire."""
    df = pd.DataFrame(avis)[["parent_asin", "rating", "timestamp", "_partition"]]

    # Watermark de Flink : le plus petit des watermarks des partitions
    watermark = df.groupby("_partition")["timestamp"].max().min() - RETARD

    # --- Fenêtres glissantes : chaque avis appartient à 6 fenêtres ---
    lignes = []
    for _, a in df.iterrows():
        premiere_fin = (a["timestamp"] // PAS_FENETRE + 1) * PAS_FENETRE
        for fin in range(premiere_fin, premiere_fin + TAILLE_FENETRE, PAS_FENETRE):
            lignes.append((a["parent_asin"], fin, a["rating"]))
    fen = pd.DataFrame(lignes, columns=["parent_asin", "fin", "rating"])
    fen = fen[fen["fin"] <= watermark]          # seulement les fenêtres fermées

    def agreger(groupes):
        g = groupes["rating"]
        res = pd.DataFrame({
            "nb_avis": g.count(),
            "note_moyenne": g.mean(),
            "nb_positifs": g.apply(lambda s: (s >= 4).sum()),
            "nb_neutres": g.apply(lambda s: (s == 3).sum()),
            "nb_negatifs": g.apply(lambda s: (s <= 2).sum()),
        })
        for c in ["positifs", "neutres", "negatifs"]:
            res[f"pct_{c}"] = res[f"nb_{c}"] * 100 / res["nb_avis"]
        return res

    par_produit = agreger(fen.groupby(["parent_asin", "fin"])).reset_index()
    global_ = agreger(fen.groupby("fin")).reset_index()
    global_["parent_asin"] = "TOUS"

    # --- Moyenne cumulée : émise seulement quand le watermark a dépassé l'avis ---
    cum = df.sort_values("timestamp").copy()
    cum["nb_avis"] = cum.groupby("parent_asin").cumcount() + 1
    cum["note_moyenne"] = (cum.groupby("parent_asin")["rating"].cumsum()
                           / cum["nb_avis"])
    cum = cum[cum["timestamp"] <= watermark]

    # --- Top 5 : on compare la note attendue à chaque rang ---
    eligibles = par_produit[par_produit["nb_avis"] >= MIN_AVIS_TOP]
    top = {}
    for fin, g in eligibles.groupby("fin"):
        meilleurs = g.sort_values(["note_moyenne", "nb_avis"], ascending=[False, False])
        pires = g.sort_values(["note_moyenne", "nb_avis"], ascending=[True, False])
        top[("top_meilleurs", fin)] = list(meilleurs["note_moyenne"].head(TOP_N))
        top[("top_pires", fin)] = list(pires["note_moyenne"].head(TOP_N))

    return par_produit, global_, cum, top, watermark


def proche(a, b):
    return abs(a - b) <= TOLERANCE


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--source-topic", default="reviews_raw")
    p.add_argument("--bootstrap", default="localhost:9092")
    args = p.parse_args()

    print(f"Lecture du topic source {args.source_topic}...")
    avis = lire_topic(args.source_topic, args.bootstrap)
    print(f"  {len(avis)} avis lus")
    if not avis:
        print("Aucun avis dans le topic source : rien a verifier.")
        return
    print("Lecture de ratings_agg et sentiment_agg...")
    ratings = lire_topic("ratings_agg", args.bootstrap)
    sentiment = lire_topic("sentiment_agg", args.bootstrap)
    print(f"  ratings_agg : {len(ratings)} messages | sentiment_agg : {len(sentiment)} messages\n")

    par_produit, global_, cum, top, watermark = calculer_attendu(avis)
    erreurs = []

    # ---------- ratings_agg : fenetre_1h ----------
    flink_fen = {(r["parent_asin"], r["window_end"]): r
                 for r in ratings if r["type_agg"] == "fenetre_1h"}
    attendu_fen = {(a["parent_asin"], ms_vers_texte(a["fin"]))
                   for _, a in par_produit.iterrows()}
    for cle in flink_fen:
        if cle not in attendu_fen:
            erreurs.append(f"fenetre_1h en trop : {cle}")
    for _, a in par_produit.iterrows():
        cle = (a["parent_asin"], ms_vers_texte(a["fin"]))
        r = flink_fen.get(cle)
        if r is None:
            erreurs.append(f"fenetre_1h manquante : {cle}")
        elif r["nb_avis"] != a["nb_avis"] or not proche(r["note_moyenne"], a["note_moyenne"]):
            erreurs.append(f"fenetre_1h différente {cle} : Flink={r['nb_avis']}/{r['note_moyenne']} "
                           f"pandas={a['nb_avis']}/{a['note_moyenne']:.3f}")
    print(f"fenetre_1h   : Flink {len(flink_fen):4d} lignes | pandas {len(par_produit):4d} lignes")

    # ---------- ratings_agg : cumulee ----------
    flink_cum = {(r["parent_asin"], r["event_time"]): r
                 for r in ratings if r["type_agg"] == "cumulee"}
    # Une ligne exactement à la frontière du watermark peut être émise ou non
    # selon le timing des partitions : on la tolère, mais pas au-delà.
    attendu_cum = {(a["parent_asin"], ms_vers_texte(a["timestamp"]))
                   for _, a in cum.iterrows()}
    limite = ms_vers_texte(watermark)
    nb_frontiere = 0
    for cle in flink_cum:
        if cle not in attendu_cum:
            if cle[1] <= limite:
                nb_frontiere += 1
            else:
                erreurs.append(f"cumulee en trop : {cle}")
    for _, a in cum.iterrows():
        cle = (a["parent_asin"], ms_vers_texte(a["timestamp"]))
        r = flink_cum.get(cle)
        if r is None:
            erreurs.append(f"cumulee manquante : {cle}")
        elif r["nb_avis"] != a["nb_avis"] or not proche(r["note_moyenne"], a["note_moyenne"]):
            erreurs.append(f"cumulee différente {cle} : Flink={r['nb_avis']}/{r['note_moyenne']} "
                           f"pandas={a['nb_avis']}/{a['note_moyenne']:.3f}")
    print(f"cumulee      : Flink {len(flink_cum):4d} lignes | pandas {len(cum):4d} lignes")
    if nb_frontiere:
        print(f"  ({nb_frontiere} ligne(s) cumulee a la frontiere du watermark : toleree)")

    # ---------- ratings_agg : Top N ----------
    nb_top = 0
    for (type_agg, fin), notes_attendues in top.items():
        lignes = sorted((r for r in ratings if r["type_agg"] == type_agg
                         and r["window_end"] == ms_vers_texte(fin)), key=lambda r: r["rang"])
        nb_top += len(lignes)
        notes_flink = [r["note_moyenne"] for r in lignes]
        if len(notes_flink) != len(notes_attendues) or not all(
                proche(f, a) for f, a in zip(notes_flink, notes_attendues)):
            erreurs.append(f"{type_agg} différent fenêtre {ms_vers_texte(fin)} : "
                           f"Flink={notes_flink} pandas={[round(n, 2) for n in notes_attendues]}")
    nb_top_attendu = sum(len(v) for v in top.values())
    print(f"top N        : Flink {nb_top:4d} lignes | pandas {nb_top_attendu:4d} lignes")

    # ---------- sentiment_agg ----------
    attendu_sent = pd.concat([par_produit, global_], ignore_index=True)
    flink_sent = {(r["parent_asin"], r["window_end"]): r for r in sentiment}
    cles_attendues = {(a["parent_asin"], ms_vers_texte(a["fin"]))
                      for _, a in attendu_sent.iterrows()}
    for cle in flink_sent:
        if cle not in cles_attendues:
            erreurs.append(f"sentiment en trop : {cle}")
    colonnes_nb = ["nb_avis", "nb_positifs", "nb_neutres", "nb_negatifs"]
    colonnes_pct = ["pct_positifs", "pct_neutres", "pct_negatifs"]
    for _, a in attendu_sent.iterrows():
        cle = (a["parent_asin"], ms_vers_texte(a["fin"]))
        r = flink_sent.get(cle)
        if r is None:
            erreurs.append(f"sentiment manquant : {cle}")
        elif any(r[c] != a[c] for c in colonnes_nb) or not all(
                proche(r[c], a[c]) for c in colonnes_pct):
            erreurs.append(f"sentiment différent {cle} : Flink={[r[c] for c in colonnes_nb]} "
                           f"pandas={[int(a[c]) for c in colonnes_nb]}")
    print(f"sentiment    : Flink {len(flink_sent):4d} lignes | pandas {len(attendu_sent):4d} lignes")

    # ---------- Bilan ----------
    print("\n=== Bilan de la vérification ===")
    if erreurs:
        print(f"{len(erreurs)} différence(s) trouvée(s). Les 10 premières :")
        for e in erreurs[:10]:
            print("  -", e)
        print("\nVERIFICATION ECHOUEE")
    else:
        print("Toutes les valeurs Flink correspondent au calcul pandas.")
        print("\nVERIFICATION REUSSIE")


if __name__ == "__main__":
    main()