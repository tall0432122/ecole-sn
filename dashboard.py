# dashboard.py — Tableau de bord Ecole-SN (Matplotlib)
# Lit les scores de risque dans Kafka (topic ecole_alerts) et dessine le tableau de bord.
import sys, json, textwrap
sys.path.insert(0, 'dags')                 # pour trouver recommandations.py
import matplotlib
matplotlib.use('Agg')                      # pas d'écran : on enregistre directement une image
import matplotlib.pyplot as plt
import pandas as pd
from kafka import KafkaConsumer
from recommandations import recommander

SEUIL_ELEVE, SEUIL_MOYEN = 0.35, 0.30      # mêmes seuils que streaming_ecole_sn.py
COULEURS = {'ELEVE': '#d62728', 'MOYEN': '#ff7f0e', 'FAIBLE': '#2ca02c'}


def niveau(score):
    """Transforme un score en niveau de risque."""
    if score >= SEUIL_ELEVE:
        return 'ELEVE'
    if score >= SEUIL_MOYEN:
        return 'MOYEN'
    return 'FAIBLE'


def barres(ax, serie, titre):
    """Dessine des barres de score, colorées selon le niveau de risque."""
    ax.bar(serie.index, serie.values, color=[COULEURS[niveau(v)] for v in serie.values])
    for i, v in enumerate(serie.values):
        ax.text(i, v, f'{v:.2f}', ha='center', va='bottom', fontsize=9)
    ax.axhline(SEUIL_ELEVE, ls='--', color=COULEURS['ELEVE'], lw=1)
    ax.axhline(SEUIL_MOYEN, ls='--', color=COULEURS['MOYEN'], lw=1)
    ax.set_title(titre, fontweight='bold')
    ax.set_ylabel('Score de risque (0 à 1)')
    ax.tick_params(axis='x', rotation=30)


# 1. Lecture des scores dans Kafka
consumer = KafkaConsumer('ecole_alerts', bootstrap_servers=['kafka:9092'],
                         auto_offset_reset='earliest', consumer_timeout_ms=15000,
                         value_deserializer=lambda v: json.loads(v.decode('utf-8')))
lignes = [m.value for m in consumer]
consumer.close()
if not lignes:
    sys.exit("Aucun message dans ecole_alerts : lance d'abord le job Spark Streaming.")

# On garde le dernier score de chaque classe (académie, type d'établissement, niveau)
df = pd.DataFrame(lignes)
df = df.drop_duplicates(subset=['academie', 'type_etab', 'niveau'], keep='last')
print(f'{len(df)} classes analysées')

# 2. Dessin du tableau de bord
fig = plt.figure(figsize=(16, 14))
gs = fig.add_gridspec(3, 2, height_ratios=[1, 1, 0.8])
fig.suptitle('Ecole-SN — Tableau de bord : risque de décrochage scolaire',
             fontsize=18, fontweight='bold')

# Graphique 1 : score moyen par académie
ax1 = fig.add_subplot(gs[0, 0])
barres(ax1, df.groupby('academie')['score_risque'].mean().sort_values(ascending=False),
       'Score de risque moyen par académie')

# Graphique 2 : score moyen par type d'établissement
ax2 = fig.add_subplot(gs[0, 1])
barres(ax2, df.groupby('type_etab')['score_risque'].mean().sort_values(ascending=False),
       "Score de risque moyen par type d'établissement")

# Graphique 3 : nombre de classes par niveau de risque
ax3 = fig.add_subplot(gs[1, 0])
compte = df['risque_decrochage'].value_counts().reindex(['ELEVE', 'MOYEN', 'FAIBLE'], fill_value=0)
ax3.bar(compte.index, compte.values, color=[COULEURS[n] for n in compte.index])
for i, v in enumerate(compte.values):
    ax3.text(i, v, str(v), ha='center', va='bottom', fontsize=10)
ax3.set_title('Nombre de classes par niveau de risque', fontweight='bold')
ax3.set_ylabel('Nombre de classes')

# Graphique 4 : top 10 des classes à risque
ax4 = fig.add_subplot(gs[1, 1])
top = df.sort_values('score_risque', ascending=False).head(10)
etiquettes = (top['academie'] + ' · ' + top['type_etab'] + ' · ' + top['niveau']).tolist()
ax4.barh(etiquettes[::-1], top['score_risque'].tolist()[::-1],
         color=[COULEURS[niveau(v)] for v in top['score_risque'].tolist()[::-1]])
ax4.set_title('Top 10 des classes à risque', fontweight='bold')
ax4.set_xlabel('Score de risque (0 à 1)')

# Bandeau du bas : alertes directeurs et recommandations
ax5 = fig.add_subplot(gs[2, :])
ax5.axis('off')
texte = 'ALERTES DIRECTEURS — 3 classes les plus à risque et recommandations de soutien scolaire\n\n'
for _, r in top.head(3).iterrows():
    reco = recommander(r['type_etab'], r['niveau'], r['note_moy'], r['abs_moy'])
    ligne = (f"• {r['academie']} / {r['type_etab']} / {r['niveau']} "
             f"(score {r['score_risque']:.2f}, note moyenne {r['note_moy']:.1f}/20) → {reco}")
    texte += textwrap.fill(ligne, width=150) + '\n\n'
ax5.text(0, 1, texte, va='top', ha='left', fontsize=10)

plt.tight_layout(rect=[0, 0, 1, 0.96])
fig.savefig('docs/captures/dashboard_ecole_sn.png', dpi=120)
print('Dashboard enregistré : docs/captures/dashboard_ecole_sn.png')