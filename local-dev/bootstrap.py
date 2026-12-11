"""Initialise uniquement les credentials du stockage S3 local, sans ecrasement."""
from pathlib import Path
import os
import secrets

target = Path(__file__).resolve().parent / ".env"
if target.exists():
    print(".env existe deja : fichier conserve.")
else:
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write("AWS_ACCESS_KEY_ID=local-" + secrets.token_hex(8) + "\n")
        f.write("AWS_SECRET_ACCESS_KEY=" + secrets.token_urlsafe(32) + "\n")
        f.write("S3_BUCKET=bigdata-project-local\n")
        f.write("PROJECT_AUTHOR=mi-ezzemouri-ece\n")
    print("Configuration locale creee. Aucune valeur sensible affichee.")
