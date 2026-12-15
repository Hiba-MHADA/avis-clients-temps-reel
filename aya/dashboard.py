"""Tableau de bord temps réel : analyse des avis clients.

Lancement (depuis le dossier aya) :  streamlit run dashboard.py
"""
import json
import time
import uuid
from datetime import datetime

import altair as alt
import numpy as np
import pandas as pd
import streamlit as st
from confluent_kafka import Consumer
from streamlit_autorefresh import st_autorefresh

from config import (BOOTSTRAP, T_ALERTS, T_RATINGS, T_SENTIMENT_AGG,
                    T_TEXT_SENTIMENT)

# ---- Réglages (modifie ici si besoin) ----
REFRESH_S = 5          # rafraîchissement automatique, en secondes
N_PRODUITS = 10        # produits affichés dans les graphiques
MAX_LIGNES = 150_000   # lignes gardées en mémoire, par topic

# ---- Palette ----
ACCENT = "#1f4e79"   # bleu marine : notes
TEAL = "#1b8a8f"     # turquoise : volumes
PURPLE = "#6b4fa0"   # violet : analyse du texte (VADER)
POS, NEU, NEG = "#2e7d4f", "#d9961a", "#b23a3a"
TEXT, MUTED, GRID = "#1c2430", "#5b6675", "#e3e7ec"
SENT_DOMAIN = ["positif", "neutre", "negatif"]
SENT_COLORS = [POS, NEU, NEG]
NOTES = [1, 2, 3, 4, 5]
NOTE_COLORS = ["#b23a3a", "#d9732a", "#e0b030", "#7cb342", "#2e7d4f"]  # 1 étoile -> 5 étoiles

TOPICS = [T_RATINGS, T_SENTIMENT_AGG, T_TEXT_SENTIMENT, T_ALERTS]

st.set_page_config(page_title="Avis clients - temps réel", layout="wide")
st_autorefresh(interval=REFRESH_S * 1000, key="auto")

st.markdown(f"""
<style>
.block-container {{ padding-top: 2.2rem; max-width: 1200px; }}
[data-testid="stToolbar"], [data-testid="stDecoration"], footer {{ display: none; }}
h1, h2, h3 {{ font-weight: 600; letter-spacing: -0.01em; }}
h3 {{ font-size: 1.05rem; margin-top: .6rem; margin-bottom: 0; }}
[data-testid="stMetricLabel"] p {{ color: {MUTED}; font-size: .82rem; }}
[data-testid="stMetricValue"] {{ font-size: 1.6rem; font-weight: 600; }}
button[data-baseweb="tab"] {{ font-size: .95rem; }}
button[data-baseweb="tab"][aria-selected="true"] {{ color: {ACCENT}; font-weight: 600; }}
.maj {{ text-align: right; color: {MUTED}; font-size: .85rem; padding-top: .6rem; }}
.kpi {{ background: #fff; border: 1px solid {GRID}; border-radius: 6px;
        padding: 12px 16px 10px 16px; }}
.kpi-l {{ color: {MUTED}; font-size: .8rem; }}
.kpi-v {{ font-size: 1.7rem; font-weight: 700; line-height: 1.3; }}
</style>
""", unsafe_allow_html=True)


# ---------------------------------------------------------------- Kafka
@st.cache_resource
def get_state():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"dashboard-{uuid.uuid4()}",  # nouveau groupe : relit tout
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(TOPICS)
    return consumer, {t: [] for t in TOPICS}


def poll(consumer, store, duree_max=2.0):
    fin = time.time() + duree_max
    while time.time() < fin:
        messages = consumer.consume(num_messages=5000, timeout=0.3)
        if not messages:
            break
        for m in messages:
            if m.error():
                continue  # ex. topic pas encore créé
            try:
                store[m.topic()].append(json.loads(m.value()))
            except (ValueError, TypeError):
                continue
    for lignes in store.values():
        if len(lignes) > MAX_LIGNES:
            del lignes[: len(lignes) - MAX_LIGNES]


consumer, store = get_state()
poll(consumer, store)


def to_df(topic, dates=(), dates_ms=()):
    df = pd.DataFrame(store[topic])
    if df.empty:
        return df
    for c in dates:
        if c in df.columns:
            df[c] = pd.to_datetime(df[c], errors="coerce")
    for c in dates_ms:
        if c in df.columns:
            df[c] = pd.to_datetime(df[c], unit="ms", errors="coerce")
    return df


ratings = to_df(T_RATINGS, dates=("window_start", "window_end", "event_time"))
props = to_df(T_SENTIMENT_AGG, dates=("window_start", "window_end"))
textes = to_df(T_TEXT_SENTIMENT, dates_ms=("timestamp",))
alertes = to_df(T_ALERTS, dates=("window_start", "window_start_precedente"))

fenetres = ratings[ratings["type_agg"] == "fenetre_1h"] if not ratings.empty else ratings
tops = (ratings[ratings["type_agg"].isin(["top_meilleurs", "top_pires"])]
        if not ratings.empty else ratings)
cumulee = pd.DataFrame()
if not ratings.empty:
    cumulee = (ratings[ratings["type_agg"] == "cumulee"]
               .sort_values("event_time")
               .groupby("parent_asin").tail(1))  # dernière mise à jour par produit


# ---------------------------------------------------------------- Helpers
def show(chart):
    chart = (chart.configure_view(strokeWidth=0)
             .configure(background="transparent")
             .configure_axis(gridColor=GRID, domainColor=GRID, tickColor=GRID,
                             labelColor=MUTED, titleColor=MUTED, labelFontSize=12,
                             titleFontSize=12, titleFontWeight="normal")
             .configure_legend(labelColor=TEXT, labelFontSize=12,
                               orient="top", direction="horizontal"))
    try:
        st.altair_chart(chart, width="stretch")
    except TypeError:  # anciennes versions de Streamlit
        st.altair_chart(chart, use_container_width=True)


def kpi(col, label, valeur, couleur):
    col.markdown(
        f'<div class="kpi" style="border-top:3px solid {couleur}">'
        f'<div class="kpi-l">{label}</div>'
        f'<div class="kpi-v" style="color:{couleur}">{valeur}</div></div>',
        unsafe_allow_html=True)


def explique(texte):
    st.caption(f"Comment lire : {texte}")


def couleur_sentiment():
    return alt.Color("sentiment:N", title=None,
                     scale=alt.Scale(domain=SENT_DOMAIN, range=SENT_COLORS))


def couleur_note(champ, type_="Q"):
    return alt.Color(f"{champ}:{type_}", legend=None,
                     scale=alt.Scale(domain=NOTES, range=NOTE_COLORS))


LIBELLES = {"pct_positifs": "positif", "pct_neutres": "neutre", "pct_negatifs": "negatif"}


def en_long(df, cle):
    long = df.melt(id_vars=cle, value_vars=list(LIBELLES),
                   var_name="sentiment", value_name="pct")
    long["sentiment"] = long["sentiment"].map(LIBELLES)
    return long


# ---------------------------------------------------------------- En-tête
t1, t2 = st.columns([3, 1])
t1.markdown("## Avis clients : analyse en temps réel")
t1.caption("Amazon Reviews 2023 · Kafka, Flink SQL, VADER")
t2.markdown(f'<div class="maj">Mis à jour à {datetime.now():%H:%M:%S}</div>',
            unsafe_allow_html=True)

with st.expander("Comment fonctionne ce tableau de bord ?"):
    st.markdown("""
**D'où viennent les données ?**
Des avis Amazon réels sont rejoués dans Kafka comme s'ils arrivaient en direct
(les dates affichées sont donc des dates simulées). Flink SQL calcule ensuite des
statistiques par produit, et ce tableau de bord les affiche au fur et à mesure.

**Les 3 étapes de la chaîne**
1. **Rejeu des avis** : les avis sont envoyés un par un dans Kafka (topic `reviews_raw`).
2. **Traitement de flux (Flink SQL)** : note moyenne par produit, proportions
   positif / neutre / négatif et classements, calculés sur des **fenêtres d'une heure
   qui avancent toutes les 10 minutes** (topics `ratings_agg` et `sentiment_agg`).
3. **Analyse avancée (ce tableau de bord)** : sentiment du texte de chaque avis avec
   VADER (topic `reviews_sentiment`) et détection des chutes de note (topic `rating_alerts`).

**Vocabulaire**
- **Positif** = note de 4 ou 5 étoiles. **Neutre** = 3 étoiles. **Négatif** = 1 ou 2 étoiles.
- **Score VADER** : de -1 (texte très négatif) à +1 (texte très positif), calculé
  sur le titre et le texte de l'avis.
- **Incohérence** : un avis dont la note et le texte se contredisent
  (5 étoiles avec un texte négatif, ou 1 étoile avec un texte positif).
- **Alerte** : la note moyenne d'un produit baisse de plus de 1 point par rapport à
  la fenêtre d'une heure plus tôt.
""")

nb_avis = len(textes)
note_globale = f"{textes['rating'].mean():.2f} / 5" if nb_avis else "-"
pct_pos = f"{100 * (textes['rating'] >= 4).mean():.0f} %" if nb_avis else "-"
nb_incoh = int(textes["incoherence"].notna().sum()) if nb_avis else 0

c1, c2, c3, c4, c5 = st.columns(5)
kpi(c1, "Avis analysés", f"{nb_avis:,}".replace(",", " "), TEAL)
kpi(c2, "Note moyenne", note_globale, ACCENT)
kpi(c3, "Avis positifs (note ≥ 4)", pct_pos, POS)
kpi(c4, "Incohérences note / texte", nb_incoh, PURPLE)
kpi(c5, "Alertes de chute de note", len(alertes), NEG if len(alertes) else MUTED)
st.write("")

tab1, tab2, tab3, tab4 = st.tabs(
    ["Vue d'ensemble", "Produits", "Sentiment du texte", "Alertes"])

# ---------------------------------------------------------------- Vue d'ensemble
with tab1:
    st.markdown("### Répartition des avis selon la note")
    explique("la barre représente tous les avis reçus. Chaque couleur est la part des "
             "avis positifs (4-5 étoiles), neutres (3) ou négatifs (1-2).")
    if nb_avis:
        r = textes["rating"]
        rep = pd.DataFrame({"sentiment": SENT_DOMAIN,
                            "avis": [int((r >= 4).sum()), int((r == 3).sum()),
                                     int((r <= 2).sum())]})
        barre = alt.Chart(rep).mark_bar().encode(
            x=alt.X("avis:Q", stack="normalize", axis=alt.Axis(format="%", title=None)),
            color=couleur_sentiment(),
            tooltip=["sentiment", "avis"]).properties(height=60)
        show(barre)
        total = rep["avis"].sum()
        m1, m2, m3 = st.columns(3)
        m1.metric("Positifs (4 et 5 étoiles)", f"{100 * rep.avis[0] / total:.0f} %")
        m2.metric("Neutres (3 étoiles)", f"{100 * rep.avis[1] / total:.0f} %")
        m3.metric("Négatifs (1 et 2 étoiles)", f"{100 * rep.avis[2] / total:.0f} %")
    else:
        st.info("En attente de reviews_sentiment.")

    g1, g2 = st.columns(2)
    with g1:
        st.markdown("### Nombre d'avis pour chaque note")
        explique("chaque barre compte les avis d'une note, de 1 à 5 étoiles. "
                 "Une barre haute à 5 étoiles signifie que la majorité des clients sont satisfaits.")
        if nb_avis:
            dist = (textes["rating"].value_counts().reindex(NOTES, fill_value=0)
                    .rename_axis("note").reset_index(name="avis"))
            graph = alt.Chart(dist).mark_bar().encode(
                x=alt.X("note:O", title="Note", axis=alt.Axis(labelAngle=0)),
                y=alt.Y("avis:Q", title="Nombre d'avis"),
                color=couleur_note("note", "O"), tooltip=["note", "avis"])
            show(graph.properties(height=250))
    with g2:
        st.markdown("### Avis reçus par heure")
        explique("chaque barre est le nombre d'avis arrivés pendant une heure (simulée). "
                 "Elle montre le rythme du flux de données.")
        if nb_avis:
            vol = (textes.dropna(subset=["timestamp"])
                   .assign(heure=lambda d: d["timestamp"].dt.floor("h"))
                   .groupby("heure").size().reset_index(name="avis"))
            graph = alt.Chart(vol).mark_bar(color=TEAL).encode(
                x=alt.X("heure:T", title=None), y=alt.Y("avis:Q", title="Avis par heure"),
                tooltip=["heure:T", "avis"])
            show(graph.properties(height=250))

    g3, g4 = st.columns(2)
    with g3:
        st.markdown("### Proportions par fenêtre")
        explique("à chaque fenêtre d'une heure, les couleurs montrent la part d'avis "
                 "positifs, neutres et négatifs. Si le rouge grandit, l'opinion se dégrade.")
        tous = (props[props["parent_asin"] == "TOUS"].sort_values("window_start")
                if not props.empty else props)
        if tous.empty:
            st.info("En attente de sentiment_agg.")
        else:
            aire = alt.Chart(en_long(tous, "window_start")).mark_area(opacity=0.9).encode(
                x=alt.X("window_start:T", title=None),
                y=alt.Y("pct:Q", title="% des avis", stack="zero"),
                color=couleur_sentiment(),
                tooltip=["window_start:T", "sentiment", alt.Tooltip("pct:Q", format=".1f")])
            show(aire.properties(height=250))
    with g4:
        st.markdown("### Note moyenne par fenêtre")
        explique("chaque point est la note moyenne de tous les produits pendant une fenêtre "
                 "d'une heure (moyenne pondérée par le nombre d'avis).")
        if fenetres.empty:
            st.info("En attente de ratings_agg.")
        else:
            moy = (fenetres.assign(p=lambda d: d["note_moyenne"] * d["nb_avis"])
                   .groupby("window_start").agg(p=("p", "sum"), n=("nb_avis", "sum"))
                   .reset_index())
            moy["note"] = moy["p"] / moy["n"]
            graph = alt.Chart(moy).mark_line(point=True, color=ACCENT).encode(
                x=alt.X("window_start:T", title=None),
                y=alt.Y("note:Q", scale=alt.Scale(domain=[1, 5]), title="Note moyenne"),
                tooltip=["window_start:T", alt.Tooltip("note:Q", format=".2f"),
                         alt.Tooltip("n:Q", title="avis")])
            show(graph.properties(height=250))

    st.markdown("### Meilleurs et moins bons produits (dernière fenêtre)")
    explique("les deux classements sont recalculés par Flink à chaque fenêtre. "
             "Le rang 1 est le produit le mieux (ou le moins bien) noté.")
    if tops.empty:
        st.info("En attente des classements dans ratings_agg.")
    else:
        dernier = tops["window_start"].max()
        st.caption(f"Fenêtre commençant le {pd.Timestamp(dernier):%d/%m/%Y à %H:%M}")
        cols = {"rang": "Rang", "parent_asin": "Produit",
                "note_moyenne": "Note moyenne", "nb_avis": "Avis"}
        a, b = st.columns(2)
        for colonne, type_agg, titre in ((a, "top_meilleurs", "Les mieux notés"),
                                         (b, "top_pires", "Les moins bien notés")):
            sel = tops[(tops["type_agg"] == type_agg) & (tops["window_start"] == dernier)]
            sel = sel.sort_values("rang")[list(cols)].rename(columns=cols)
            sel["Note moyenne"] = sel["Note moyenne"].round(2)
            colonne.markdown(f"**{titre}**")
            colonne.dataframe(sel, hide_index=True, width="stretch")

# ---------------------------------------------------------------- Produits
with tab2:
    if cumulee.empty:
        st.info("En attente de données dans ratings_agg.")
    else:
        top = cumulee.nlargest(N_PRODUITS, "nb_avis")
        p1, p2 = st.columns(2)
        with p1:
            st.markdown(f"### Note moyenne des {N_PRODUITS} produits les plus commentés")
            explique("plus la barre est longue et verte, mieux le produit est noté. "
                     "Rouge = mal noté.")
            barres = alt.Chart(top).mark_bar().encode(
                y=alt.Y("parent_asin:N", sort="-x", title=None),
                x=alt.X("note_moyenne:Q", title="Note moyenne cumulée",
                        scale=alt.Scale(domain=[0, 5])),
                color=couleur_note("note_moyenne"),
                tooltip=["parent_asin", "nb_avis",
                         alt.Tooltip("note_moyenne:Q", format=".2f")])
            show(barres.properties(height=28 * len(top) + 30))
        with p2:
            st.markdown("### Nombre d'avis de ces produits")
            explique("même classement de produits, mais on regarde combien d'avis ils ont "
                     "reçus. Plus il y a d'avis, plus la note moyenne est fiable.")
            volumes = alt.Chart(top).mark_bar(color=TEAL).encode(
                y=alt.Y("parent_asin:N", sort=alt.EncodingSortField("note_moyenne", order="descending"),
                        title=None),
                x=alt.X("nb_avis:Q", title="Nombre d'avis"),
                tooltip=["parent_asin", "nb_avis"])
            show(volumes.properties(height=28 * len(top) + 30))

        st.markdown("### Popularité et qualité des produits")
        explique("chaque point est un produit. À droite, il a beaucoup d'avis. En haut, il est "
                 "bien noté. Les produits en bas à droite sont populaires mais décevants.")
        nuage = cumulee[cumulee["nb_avis"] >= 2].nlargest(500, "nb_avis")
        if nuage.empty:
            st.caption("Pas encore de produit avec au moins 2 avis.")
        else:
            points = alt.Chart(nuage).mark_circle(size=80, opacity=0.75).encode(
                x=alt.X("nb_avis:Q", title="Nombre d'avis (échelle logarithmique)",
                        scale=alt.Scale(type="log")),
                y=alt.Y("note_moyenne:Q", title="Note moyenne",
                        scale=alt.Scale(domain=[1, 5])),
                color=couleur_note("note_moyenne"),
                tooltip=["parent_asin", "nb_avis",
                         alt.Tooltip("note_moyenne:Q", format=".2f")])
            show(points.properties(height=300))

        st.markdown("### Évolution d'un produit")
        explique("choisis un produit : la courbe montre sa note moyenne heure par heure.")
        produit = st.selectbox("Produit", top["parent_asin"].tolist(),
                               label_visibility="collapsed")
        hist = fenetres[fenetres["parent_asin"] == produit].sort_values("window_start")
        if hist.empty:
            st.caption("Aucune fenêtre fermée pour ce produit pour l'instant.")
        else:
            ligne = alt.Chart(hist).mark_line(point=True, color=ACCENT).encode(
                x=alt.X("window_start:T", title=None),
                y=alt.Y("note_moyenne:Q", scale=alt.Scale(domain=[0, 5]),
                        title="Note moyenne sur 1 h"),
                tooltip=["window_start:T", "nb_avis",
                         alt.Tooltip("note_moyenne:Q", format=".2f")])
            show(ligne.properties(height=240))

        st.markdown("### Proportions par produit")
        explique("pour chaque produit, la part d'avis positifs (vert), neutres (orange) "
                 "et négatifs (rouge) dans sa dernière fenêtre.")
        if not props.empty:
            pp = props[props["parent_asin"].isin(top["parent_asin"])]
            pp = pp.sort_values("window_start").groupby("parent_asin").tail(1)
            empile = alt.Chart(en_long(pp, "parent_asin")).mark_bar().encode(
                y=alt.Y("parent_asin:N", title=None),
                x=alt.X("pct:Q", title="% des avis (dernière fenêtre du produit)",
                        stack="zero"),
                color=couleur_sentiment(),
                tooltip=["parent_asin", "sentiment", alt.Tooltip("pct:Q", format=".0f")])
            show(empile.properties(height=28 * len(pp) + 30))

# ---------------------------------------------------------------- Sentiment du texte
with tab3:
    if textes.empty:
        st.info("En attente de reviews_sentiment (lancer sentiment_consumer.py).")
    else:
        ct = (textes.groupby(["rating", "sentiment_texte"]).size()
              .reset_index(name="avis"))
        a, b = st.columns(2)
        with a:
            st.markdown("### Sentiment du texte selon la note (nombre d'avis)")
            explique("chaque case compte les avis d'une note (lignes) dont le texte est "
                     "positif, neutre ou négatif (colonnes). Plus la case est foncée, plus il y en a.")
            seuil = ct["avis"].max() / 2
            base = alt.Chart(ct).encode(
                x=alt.X("sentiment_texte:N", sort=SENT_DOMAIN, title="Texte (VADER)",
                        axis=alt.Axis(labelAngle=0)),
                y=alt.Y("rating:O", sort="descending", title="Note"))
            carte = base.mark_rect().encode(
                color=alt.Color("avis:Q", legend=None, scale=alt.Scale(scheme="blues")))
            nombres = base.mark_text(fontWeight="bold").encode(
                text="avis:Q",
                color=alt.condition(alt.datum.avis > seuil, alt.value("white"),
                                    alt.value(TEXT)))
            show((carte + nombres).properties(height=260))
        with b:
            st.markdown("### Sentiment du texte selon la note (en %)")
            explique("pour chaque note, la barre est coupée selon le sentiment du texte. "
                     "Si la note et le texte concordent, le vert domine en haut et le rouge en bas.")
            pct = ct.copy()
            pct["pct"] = 100 * pct["avis"] / pct.groupby("rating")["avis"].transform("sum")
            pct["ordre"] = pct["sentiment_texte"].map({"positif": 0, "neutre": 1, "negatif": 2})
            empile = alt.Chart(pct).mark_bar().encode(
                y=alt.Y("rating:O", sort="descending", title="Note"),
                x=alt.X("pct:Q", title="% des avis de cette note", stack="zero"),
                color=alt.Color("sentiment_texte:N", title=None,
                                scale=alt.Scale(domain=SENT_DOMAIN, range=SENT_COLORS)),
                order=alt.Order("ordre:Q", sort="ascending"),
                tooltip=["rating", "sentiment_texte", alt.Tooltip("pct:Q", format=".0f")])
            show(empile.properties(height=260))

        c, d = st.columns(2)
        with c:
            st.markdown("### Score VADER moyen par note")
            explique("le score moyen du texte pour chaque note. Il doit monter avec la note : "
                     "vert = texte plutôt positif, rouge = plutôt négatif.")
            moy = textes.groupby("rating")["compound"].mean().reset_index()
            barres = alt.Chart(moy).mark_bar().encode(
                x=alt.X("rating:O", title="Note", axis=alt.Axis(labelAngle=0)),
                y=alt.Y("compound:Q", title="Score moyen (de -1 à +1)"),
                color=alt.condition(alt.datum.compound > 0, alt.value(POS), alt.value(NEG)),
                tooltip=["rating", alt.Tooltip("compound:Q", format=".2f")])
            show(barres.properties(height=260))
        with d:
            st.markdown("### Distribution des scores VADER")
            explique("chaque barre compte les avis dont le score est dans une tranche. "
                     "Une bosse à droite signifie que la plupart des textes sont positifs.")
            compte, bords = np.histogram(textes["compound"], bins=20, range=(-1, 1))
            histo = pd.DataFrame({"debut": bords[:-1], "fin": bords[1:], "avis": compte})
            graph = alt.Chart(histo).mark_bar(color=PURPLE).encode(
                x=alt.X("debut:Q", bin="binned", title="Score VADER (-1 négatif, +1 positif)"),
                x2="fin:Q", y=alt.Y("avis:Q", title="Nombre d'avis"),
                tooltip=["debut", "fin", "avis"])
            show(graph.properties(height=260))

        incoh = textes[textes["incoherence"].notna()]
        st.markdown(f"### Incohérences note / texte ({len(incoh)} avis, "
                    f"{100 * len(incoh) / len(textes):.2f} %)")
        explique("ce sont les avis où la note et le texte se contredisent. Ils peuvent "
                 "venir d'une erreur de clic, d'ironie ou d'une limite de VADER.")
        if incoh.empty:
            st.caption("Aucune incohérence détectée.")
        else:
            noms = {"5_etoiles_texte_negatif": "5 étoiles, texte négatif",
                    "1_etoile_texte_positif": "1 étoile, texte positif"}
            types = incoh["incoherence"].map(noms).value_counts().reset_index()
            types.columns = ["type", "avis"]
            graph = alt.Chart(types).mark_bar(size=28).encode(
                y=alt.Y("type:N", title=None, sort="-x",
                        axis=alt.Axis(labelLimit=300)),
                x=alt.X("avis:Q", title="Nombre d'avis"),
                color=alt.Color("type:N", legend=None, scale=alt.Scale(
                    domain=list(noms.values()), range=[NEU, PURPLE])),
                tooltip=["type", "avis"])
            show(graph.properties(height=170))
            tab = incoh.tail(50).iloc[::-1][
                ["parent_asin", "rating", "compound", "incoherence", "extrait"]]
            tab["incoherence"] = tab["incoherence"].map(noms)
            tab = tab.rename(columns={"parent_asin": "Produit", "rating": "Note",
                                      "compound": "Score VADER", "incoherence": "Type",
                                      "extrait": "Extrait"})
            st.dataframe(tab, hide_index=True, width="stretch")

# ---------------------------------------------------------------- Alertes
with tab4:
    st.markdown("### Chutes brutales de la note moyenne")
    explique("une alerte est créée quand la note d'un produit baisse de plus de 1 point "
             "par rapport à la fenêtre d'une heure plus tôt (les deux fenêtres ne partagent "
             "aucun avis).")
    if alertes.empty:
        st.success("Aucune alerte pour le moment.")
    else:
        recent = alertes.sort_values("window_start", ascending=False).head(15).copy()
        recent["etiquette"] = (recent["parent_asin"] + " · "
                               + recent["window_start"].dt.strftime("%d/%m %H:%M"))
        graph = alt.Chart(recent).mark_bar(color=NEG).encode(
            y=alt.Y("etiquette:N", sort="-x", title=None),
            x=alt.X("chute:Q", title="Chute de la note moyenne (points)"),
            tooltip=["parent_asin", "note_precedente", "note_actuelle", "chute"])
        show(graph.properties(height=26 * len(recent) + 30))

        tab = alertes.sort_values("window_start", ascending=False).head(100)[
            ["parent_asin", "window_start_precedente", "window_start",
             "note_precedente", "note_actuelle", "chute", "nb_avis_precedent",
             "nb_avis_actuel"]]
        tab = tab.rename(columns={
            "parent_asin": "Produit", "window_start_precedente": "Fenêtre précédente",
            "window_start": "Fenêtre", "note_precedente": "Note avant",
            "note_actuelle": "Note après", "chute": "Chute",
            "nb_avis_precedent": "Avis avant", "nb_avis_actuel": "Avis après"})
        st.dataframe(tab, hide_index=True, width="stretch")

st.caption(f"Source : {BOOTSTRAP} · {len(textes)} avis analysés · "
           f"{len(fenetres)} fenêtres Flink · {len(alertes)} alertes")