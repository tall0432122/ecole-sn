# trainer_server.py — petit serveur qui lance l'entraînement quand Airflow le demande
from http.server import BaseHTTPRequestHandler, HTTPServer
import subprocess

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        """Lance spark-submit. Renvoie 200 si l'entraînement a réussi, 500 sinon."""
        resultat = subprocess.run(
            ['/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
             '--conf', 'spark.driver.host=trainer',
             '/opt/models/train_decrochage_model.py'],
            capture_output=True, text=True)
        code = 200 if resultat.returncode == 0 else 500
        self.send_response(code)
        self.end_headers()
        texte = resultat.stdout[-2000:] + '\n' + resultat.stderr[-2000:]
        self.wfile.write(texte.encode('utf-8'))

HTTPServer(('0.0.0.0', 8000), Handler).serve_forever()