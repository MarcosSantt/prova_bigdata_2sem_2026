"""Carrega a amostra no modelo dimensional (SQLite em memória) e executa a consulta
analítica de docs/modelo-dimensional.sql, para verificar DDL e consulta.

uso: python scripts/testar_modelo_dimensional.py [diretorio_dados]
"""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
from mercadofacil.estagios.nlp import classificar  # noqa: E402

CHAVE_DEMO = b"chave-de-demonstracao"  # em produção: segredo fora do lake (Secrets Manager)
MESES = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho",
         "agosto", "setembro", "outubro", "novembro", "dezembro"]


def main() -> None:
    dados = Path(sys.argv[1]) if len(sys.argv) > 1 else RAIZ / "data" / "amostra"
    sql = (RAIZ / "docs" / "modelo-dimensional.sql").read_text(encoding="utf-8")
    ddl, consulta = sql.split("WITH funil AS", 1)
    consulta = "WITH funil AS" + consulta

    banco = sqlite3.connect(":memory:")
    banco.executescript(ddl)

    produtos = json.loads((dados / "products.json").read_text(encoding="utf-8"))
    sk_produto = {}
    for i, p in enumerate(produtos, start=1):
        sk_produto[p["product_id"]] = i
        banco.execute(
            "INSERT INTO dim_produto (sk_produto, product_id, titulo, marca, categoria, preco_catalogo, valido_de) "
            "VALUES (?, ?, ?, ?, ?, ?, '2024-01-01')",
            (i, p["product_id"], p["title"], p["brand"], p["category"], p["price"]),
        )
    preco = {p["product_id"]: p["price"] for p in produtos}

    eventos = [json.loads(l) for l in (dados / "events.jsonl").read_text(encoding="utf-8").splitlines() if l]
    tipos = {"view": 1, "add_to_cart": 2, "purchase": 3}
    usuarios, datas = {}, set()
    for e in eventos:
        momento = datetime.fromtimestamp(e["ts"], tz=timezone.utc)
        sk_tempo = int(momento.strftime("%Y%m%d"))
        if sk_tempo not in datas:
            datas.add(sk_tempo)
            banco.execute(
                "INSERT INTO dim_tempo VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (sk_tempo, momento.date().isoformat(), momento.year, (momento.month - 1) // 3 + 1,
                 momento.month, MESES[momento.month - 1], momento.day, momento.isoweekday() % 7 + 1,
                 momento.isoweekday() >= 6),
            )
        if e["user_id"] not in usuarios:
            usuarios[e["user_id"]] = len(usuarios) + 1
            digest = hmac.new(CHAVE_DEMO, str(e["user_id"]).encode(), hashlib.sha256).hexdigest()
            banco.execute("INSERT INTO dim_usuario VALUES (?, ?, ?, NULL)",
                          (usuarios[e["user_id"]], digest, e["user_id"] % 10))
        receita = e["price"] if e["event_type"] == "purchase" else 0
        banco.execute(
            "INSERT INTO fato_eventos VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)",
            (e["event_id"], sk_tempo, sk_produto[e["product_id"]], usuarios[e["user_id"]],
             tipos[e["event_type"]], momento.hour, e["ts"], e["price"], receita,
             round(e["price"] / preco[e["product_id"]], 4)),
        )

    sentimentos = {"neg": 1, "neu": 2, "pos": 3}
    for linha in (dados / "reviews.jsonl").read_text(encoding="utf-8").splitlines():
        if not linha:
            continue
        r = json.loads(linha)
        tokens, sentimento = classificar(r["text"])
        banco.execute("INSERT INTO fato_avaliacoes VALUES (?, ?, ?, 1, ?, ?)",
                      (r["review_id"], sk_produto[r["product_id"]], sentimentos[sentimento], r["rating"], tokens))

    cursor = banco.execute(consulta)
    colunas = [c[0] for c in cursor.description]
    linhas = [[str(v) for v in l] for l in cursor.fetchall()]
    larguras = [max(len(c), *(len(l[i]) for l in linhas)) for i, c in enumerate(colunas)]
    print(" | ".join(c.ljust(w) for c, w in zip(colunas, larguras)))
    print("-+-".join("-" * w for w in larguras))
    for l in linhas:
        print(" | ".join(v.ljust(w) for v, w in zip(l, larguras)))


if __name__ == "__main__":
    main()
