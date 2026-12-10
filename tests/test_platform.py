import unittest
import json
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class TestDataPlatform(unittest.TestCase):

    # Validar sintaxis de pipelines Python
    def test_python_syntax(self):
        files = list((ROOT / "build/src").rglob("*.py"))
        self.assertTrue(files)

        for file in files:
            ast.parse(file.read_text())

    # Validar estructura de los orquestadores
    def test_workflows(self):
        files = list((ROOT / "build/orchestration").glob("*.json"))
        self.assertEqual(len(files), 2)

        for file in files:
            workflow = json.loads(file.read_text())
            self.assertIn("main", workflow)
            self.assertIn("steps", workflow["main"])

    # Validar existencia de scripts SQL
    def test_sql_files(self):
        files = list((ROOT / "build/sql").rglob("*.sql"))
        self.assertGreaterEqual(len(files), 7)

        for file in files:
            self.assertTrue(file.read_text().strip())

    # Validar que no queden parámetros sin resolver
    def test_configuration(self):
        for file in (ROOT / "build").rglob("*"):
            if file.suffix in [".py", ".sql", ".json"]:
                content = file.read_text()

                for variable in [
                    "GCP_PROJECT_ID",
                    "GCP_PROJECT_NUMBER",
                    "GCS_BUCKET"
                ]:
                    self.assertNotIn("${" + variable + "}", content)


if __name__ == "__main__":
    unittest.main()
