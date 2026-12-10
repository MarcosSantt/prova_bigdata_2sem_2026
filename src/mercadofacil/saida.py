"""Funções de gravação comuns a todos os estágios (regras gerais de saída)."""
from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Iterable, Sequence


def preparar_destino(caminho: str | Path) -> Path:
    """Garante que o diretório pai do arquivo de saída exista."""
    destino = Path(caminho)
    destino.parent.mkdir(parents=True, exist_ok=True)
    return destino


def gravar_csv(caminho: str | Path, cabecalho: Sequence[str], linhas: Iterable[Sequence[Any]]) -> None:
    """Grava CSV UTF-8, separador vírgula, com cabeçalho e quebra de linha ``\\n``."""
    destino = preparar_destino(caminho)
    with destino.open("w", encoding="utf-8", newline="") as arquivo:
        escritor = csv.writer(arquivo, delimiter=",", lineterminator="\n")
        escritor.writerow(cabecalho)
        for linha in linhas:
            escritor.writerow(linha)


def para_json(objeto: Any) -> str:
    """Serializa em JSON UTF-8 com chaves ordenadas."""
    return json.dumps(objeto, ensure_ascii=False, sort_keys=True, indent=2)


def gravar_json(caminho: str | Path, objeto: Any) -> None:
    """Grava um objeto JSON (UTF-8, chaves ordenadas) em um único arquivo."""
    destino = preparar_destino(caminho)
    destino.write_text(para_json(objeto) + "\n", encoding="utf-8")


def ler_csv(caminho: str | Path) -> list[dict[str, str]]:
    """Lê um CSV com cabeçalho e devolve as linhas como dicionários de texto."""
    with Path(caminho).open("r", encoding="utf-8", newline="") as arquivo:
        return list(csv.DictReader(arquivo))


def dinheiro(valor: float) -> str:
    """Formata valor monetário/percentual com exatamente 2 casas decimais."""
    return f"{valor:.2f}"
