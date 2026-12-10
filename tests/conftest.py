"""Configuração comum dos testes: caminhos e execução do run.sh."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
AMOSTRA = RAIZ / "data" / "amostra"
RUN_SH = RAIZ / "run.sh"

sys.path.insert(0, str(RAIZ / "src"))


def rodar(*argumentos: str, cwd: Path | None = None) -> subprocess.CompletedProcess:
    """Executa ``run.sh`` como a correção faria e devolve o processo concluído."""
    return subprocess.run(
        [str(RUN_SH), *argumentos],
        cwd=str(cwd or RAIZ),
        capture_output=True,
        text=True,
        timeout=600,
    )


@pytest.fixture(scope="session")
def saidas(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Executa o pipeline uma vez, mantendo os artefatos para os testes."""
    destino = tmp_path_factory.mktemp("artefatos")
    proc = rodar(
        "pipeline", "--input", str(AMOSTRA), "--output", str(destino / "resumo.json"),
        "--artefatos", str(destino),
    )
    assert proc.returncode == 0, proc.stderr
    return destino
