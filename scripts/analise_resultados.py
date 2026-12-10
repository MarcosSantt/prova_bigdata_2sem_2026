"""Métricas de apoio a docs/analise.md, calculadas sobre um diretório de dados.

uso: python scripts/analise_resultados.py <diretorio_dados> <saida.json>

Calcula, com a mesma divisão do estágio ml:
* acurácia da árvore, linha de base (classe majoritária), matriz de confusão,
  precisão/recall/F1 da classe "converteu" e a acurácia de uma árvore que
  usasse event_type_idx (para evidenciar o vazamento);
* tabela cruzada sentimento calculado × rating das reviews.
"""
from __future__ import annotations

import json
import sys
from collections import Counter
from pathlib import Path

import pandas as pd
from sklearn.dummy import DummyClassifier
from sklearn.metrics import accuracy_score, confusion_matrix, precision_recall_fscore_support
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mercadofacil.estagios.nlp import classificar  # noqa: E402

FEATURES = ["price", "price_ratio", "user_bucket"]


def metricas_ml(caminho: Path) -> dict:
    dados = pd.read_parquet(caminho)
    y = dados["converteu"]
    X_tr, X_te, y_tr, y_te = train_test_split(dados[FEATURES], y, test_size=0.3, random_state=42, shuffle=True)
    arvore = DecisionTreeClassifier(random_state=42).fit(X_tr, y_tr)
    previsto = arvore.predict(X_te)
    base = DummyClassifier(strategy="most_frequent").fit(X_tr, y_tr)
    p, r, f, _ = precision_recall_fscore_support(y_te, previsto, average="binary", zero_division=0)

    com_vazamento = FEATURES + ["event_type_idx"]
    Xv_tr, Xv_te, yv_tr, yv_te = train_test_split(dados[com_vazamento], y, test_size=0.3, random_state=42, shuffle=True)
    vazada = DecisionTreeClassifier(random_state=42).fit(Xv_tr, yv_tr)

    return {
        "linhas": int(len(dados)),
        "linhas_teste": int(len(y_te)),
        "proporcao_converteu": round(float(y.mean()), 4),
        "acuracia_arvore": round(float(accuracy_score(y_te, previsto)), 4),
        "acuracia_linha_de_base_majoritaria": round(float(accuracy_score(y_te, base.predict(X_te))), 4),
        "matriz_confusao_[[vn,fp],[fn,vp]]": confusion_matrix(y_te, previsto, labels=[0, 1]).tolist(),
        "precisao_converteu": round(float(p), 4),
        "recall_converteu": round(float(r), 4),
        "f1_converteu": round(float(f), 4),
        "profundidade_arvore": int(arvore.get_depth()),
        "folhas_arvore": int(arvore.get_n_leaves()),
        "acuracia_treino": round(float(accuracy_score(y_tr, arvore.predict(X_tr))), 4),
        "acuracia_com_event_type_idx": round(float(accuracy_score(yv_te, vazada.predict(Xv_te))), 4),
        "correlacao_event_type_idx_converteu": round(float(dados["event_type_idx"].corr(y)), 4),
    }


def sentimento_vs_rating(caminho: Path) -> dict:
    cruzada: Counter = Counter()
    textos: dict[str, tuple[str, set]] = {}
    with caminho.open(encoding="utf-8") as arquivo:
        for linha in arquivo:
            if not linha.strip():
                continue
            review = json.loads(linha)
            _, sentimento = classificar(review["text"])
            cruzada[(sentimento, int(review["rating"]))] += 1
            textos.setdefault(review["text"], (sentimento, set()))[1].add(int(review["rating"]))
    total = sum(cruzada.values())
    coerentes = sum(
        n for (s, r), n in cruzada.items() if (s == "pos" and r >= 4) or (s == "neg" and r <= 2) or (s == "neu" and r == 3)
    )
    return {
        "total_reviews": total,
        "tabela_sentimento_x_rating": {
            s: {str(r): cruzada.get((s, r), 0) for r in range(1, 6)} for s in ("neg", "neu", "pos")
        },
        "concordancia_sentimento_rating": round(coerentes / total, 4) if total else None,
        "textos_distintos": {t: {"sentimento": s, "ratings": sorted(rs)} for t, (s, rs) in sorted(textos.items())},
    }


def main() -> None:
    base, saida = Path(sys.argv[1]), Path(sys.argv[2])
    resultado = {
        "ml": metricas_ml(base / "features.parquet"),
        "nlp": sentimento_vs_rating(base / "reviews.jsonl"),
    }
    saida.parent.mkdir(parents=True, exist_ok=True)
    saida.write_text(json.dumps(resultado, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(resultado, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
