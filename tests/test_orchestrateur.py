"""Tests de l'orchestrateur réel, avec des étapes factices et sans MinIO."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

RACINE = Path(__file__).resolve().parents[1]
FACTICE = """import os, sys
n = os.path.basename(sys.argv[0]).split("_")[0]
with open(os.environ["TRACE"], "a") as f:
    f.write(n + "\\n")
sys.exit(1 if n == os.environ.get("ECHEC") else 0)
"""


@pytest.fixture
def lancer(tmp_path):
    pipeline = tmp_path / "src" / "pipeline"
    pipeline.mkdir(parents=True)
    shutil.copy(RACINE / "orchestrateur.py", tmp_path)
    shutil.copytree(RACINE / "src" / "pipeline" / "common", pipeline / "common")
    for script in (RACINE / "src" / "pipeline").glob("*.py"):
        (pipeline / script.name).write_text(FACTICE, encoding="utf-8")
    trace = tmp_path / "trace.txt"

    def _lancer(*args, echec=""):
        trace.write_text("")
        env = {**os.environ, "ECHEC": echec, "TRACE": str(trace), "LOG_TO_FILE": "false",
               "MINIO_ENDPOINT": "", "MINIO_ACCESS_KEY": "", "MINIO_SECRET_KEY": "",
               "PYTHONIOENCODING": "utf-8"}
        res = subprocess.run([sys.executable, "orchestrateur.py", *args], cwd=tmp_path,
                             env=env, capture_output=True)
        return res.returncode, trace.read_text().split()

    _lancer.etat = tmp_path / "reports" / ".pipeline_state.json"
    return _lancer


def test_resume_reprend_le_plan_interrompu(lancer):
    assert lancer("--depuis", "05", echec="08") == (1, ["05", "06", "07", "07a", "07b", "08"])
    assert lancer("--resume") == (0, ["08", "09", "10"])
    assert not lancer.etat.exists()


def test_resume_ancien_etat_relance_tout_l_aval(lancer):
    lancer.etat.parent.mkdir()
    lancer.etat.write_text(json.dumps({"completed": ["05", "06", "07", "07a", "07b"]}))
    code, etapes = lancer("--resume")
    assert code == 0
    assert etapes == ["01", "02", "03", "03b", "03c", "04", "05", "06", "07", "07a", "07b",
                      "08", "09", "10"]


def test_echec_immediat_remplace_un_etat_plus_ancien(lancer):
    lancer("--depuis", "05", echec="08")
    assert lancer("--depuis", "03", echec="03") == (1, ["03"])
    assert lancer("--resume")[1][:4] == ["03", "03b", "03c", "04"]


def test_echec_optionnel_ne_bloque_pas(lancer):
    code, etapes = lancer("--etapes", "04", "05", echec="04")
    assert (code, etapes) == (0, ["04", "05"])


def test_id_inconnu_refuse(lancer):
    assert lancer("--etapes", "07", "ZZ") == (1, [])


def test_resume_incompatible_avec_depuis(lancer):
    assert lancer("--resume", "--depuis", "05") == (2, [])
