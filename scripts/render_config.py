import os
import re
from pathlib import Path

# Directorio raíz del repositorio
root = Path(__file__).resolve().parents[1]

# Variables requeridas
required = [
    "GCP_PROJECT_ID",
    "GCP_PROJECT_NUMBER",
    "GCS_BUCKET"
]

# Validar configuración
for variable in required:
    if not os.environ.get(variable):
        raise SystemExit(f"Missing environment variable: {variable}")

# Generar archivos ejecutables sin modificar las plantillas
for directory in ["src", "sql", "orchestration"]:
    for source in (root / directory).rglob("*"):

        if source.suffix not in [".py", ".sql", ".json"]:
            continue

        content = source.read_text()

        for variable in required:
            content = content.replace(
                "${" + variable + "}",
                os.environ[variable]
            )

        target = root / "build" / source.relative_to(root)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)

        print(f"[OK] {target.relative_to(root)}")

print("Configuration rendered successfully")
