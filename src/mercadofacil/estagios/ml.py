"""Estágio ``ml``: classificação de conversão com árvore de decisão (scikit-learn)."""
from __future__ import annotations

import pandas as pd
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

from mercadofacil.saida import gravar_json

FEATURES = ["price", "price_ratio", "user_bucket"]
ROTULO = "converteu"


def calcular(entrada: str) -> float:
    """Treina a árvore com a configuração fixada e devolve a acurácia de teste."""
    dados = pd.read_parquet(entrada)
    X = dados[FEATURES]
    y = dados[ROTULO]
    X_treino, X_teste, y_treino, y_teste = train_test_split(
        X, y, test_size=0.3, random_state=42, shuffle=True
    )
    modelo = DecisionTreeClassifier(random_state=42)
    modelo.fit(X_treino, y_treino)
    return round(float(accuracy_score(y_teste, modelo.predict(X_teste))), 4)


def executar(entrada: str, saida: str) -> float:
    """Grava ``ml_metrics.json`` no formato ``{"accuracy": <float>}``."""
    acuracia = calcular(entrada)
    gravar_json(saida, {"accuracy": acuracia})
    return acuracia
