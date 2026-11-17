# hbase_setup.py — Tables HBase Ecole-SN
import happybase, logging
logger = logging.getLogger('HBaseSetup')

def create_ecole_sn_tables():
    """Crée les 3 tables HBase du projet Ecole-SN."""
    conn = happybase.Connection('hbase', port=9090, timeout=10000)
    conn.open()
    tables = {
        # Élèves à risque de décrochage (anonymisés)
        b'ecole:eleves_risque': {'meta': {'max_versions': 1}},
        # Alertes par établissement (TTL 30 jours = 2592000 secondes)
        b'ecole:alertes_directeur': {'alerte': {'max_versions': 1, 'time_to_live': 2592000}},
        # KPIs académie (taux de réussite prédit)
        b'ecole:stats_academie': {'meta': {'max_versions': 1}},
    }
    existantes = [t.decode() for t in conn.tables()]
    for nom_b, fam in tables.items():
        nom = nom_b.decode()
        if nom not in existantes:
            conn.create_table(nom_b, fam)
            logger.info(f'Table {nom} créée ✓')
    conn.close()

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    create_ecole_sn_tables()