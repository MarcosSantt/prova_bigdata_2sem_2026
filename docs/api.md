# API de consulta da MercadoFacil

Serviço HTTP local que expõe os resultados do pipeline (receita por categoria,
ranking do dashboard e resumo) para consulta por outros sistemas. É a camada de
**consumo** do desenho de arquitetura (`docs/img/arquitetura.png`).

## Como subir

A API lê um diretório com as saídas dos estágios anteriores:

| Arquivo | Gerado pelo estágio |
|---|---|
| `revenue_by_category.csv` | `sql` |
| `top_categories.csv` | `dw` |
| `dashboard_dataset.csv` | `viz` |
| `pipeline_summary.json` | `pipeline` |

O jeito mais simples de produzir esse diretório é rodar o pipeline mantendo
os artefatos intermediários (opção `--artefatos`):

```bash
./run.sh pipeline --input data/amostra --output saida/pipeline_summary.json --artefatos saida
./run.sh api --input saida               # porta padrão 8000
./run.sh api --input saida --port 9000   # outra porta
```

No container:

```bash
docker build -t mercadofacil .
docker run --rm -p 8000:8000 mercadofacil bash -c \
  "./run.sh pipeline --input data/amostra --output /tmp/s/pipeline_summary.json --artefatos /tmp/s \
   && ./run.sh api --input /tmp/s"
```

Comportamento do processo:

- escuta em `0.0.0.0` e roda em primeiro plano até receber `Ctrl+C` ou `SIGTERM`;
- lê os quatro arquivos **uma vez na inicialização** e não escreve nada;
- fica pronta em menos de 1 s, já que não depende de Spark (o requisito é 30 s);
- se o diretório não existir ou faltar algum arquivo, termina com código diferente de 0 e a mensagem do erro;
- cada requisição é atendida em uma *thread* própria (`ThreadingHTTPServer`), então clientes concorrentes não esperam uns pelos outros.

## Contrato

Todas as respostas são JSON em UTF-8 (`Content-Type: application/json; charset=utf-8`),
com chaves ordenadas. Valores monetários e percentuais são **texto com 2 casas decimais**,
exatamente como nos CSVs, para não perder a formatação (`"885.50"` e não `885.5`).

| Método e caminho | Status | Resposta |
|---|---|---|
| `GET /health` | 200 | `{"status": "ok"}` |
| `GET /receita-por-categoria` | 200 | lista de `{"category", "revenue"}` ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | 200 | um objeto `{"category", "revenue"}` |
| | 404 | `{"erro": "categoria não encontrada: <categoria>"}` |
| `GET /top-categorias` | 200 | lista de `{"category", "pct_share", "rank", "revenue"}` ordenada por `rank`; `rank` é inteiro |
| `GET /resumo` | 200 | conteúdo de `pipeline_summary.json` |

### Erros

| Situação | Status | Corpo |
|---|---|---|
| Caminho inexistente (qualquer método) | 404 | `{"erro": "caminho não encontrado: <caminho>"}` |
| Categoria inexistente | 404 | `{"erro": "categoria não encontrada: <categoria>"}` |
| Método diferente de `GET` em caminho existente (`POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, `OPTIONS`) | 405 | `{"erro": "método <M> não permitido em <caminho>"}` + cabeçalho `Allow: GET` |

Detalhes de roteamento: a *query string* é ignorada, uma barra final é
tolerada (`/health/` = `/health`) e o nome da categoria é decodificado da URL
(`%C3%A7` vira `ç`).

## Exemplos

Valores obtidos com a amostra (`data/amostra`, seed 42).

```bash
$ curl -s http://localhost:8000/health
{"status": "ok"}

$ curl -s http://localhost:8000/receita-por-categoria
[{"category": "eletronicos", "revenue": "679.58"}, {"category": "livros", "revenue": "885.52"}, {"category": "moda", "revenue": "251.16"}]

$ curl -s http://localhost:8000/receita-por-categoria/livros
{"category": "livros", "revenue": "885.52"}

$ curl -s -i http://localhost:8000/receita-por-categoria/brinquedos
HTTP/1.1 404 Not Found
Content-Type: application/json; charset=utf-8

{"erro": "categoria não encontrada: brinquedos"}

$ curl -s http://localhost:8000/top-categorias
[{"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"}, {"category": "eletronicos", "pct_share": "37.42", "rank": 2, "revenue": "679.58"}, {"category": "moda", "pct_share": "13.83", "rank": 3, "revenue": "251.16"}]

$ curl -s http://localhost:8000/resumo
{"categorias_ranqueadas": ["livros", "eletronicos", "moda"], "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40}, "ml_accuracy": 0.9444, "products_por_categoria": {"eletronicos": 4, "livros": 3, "moda": 3}, "sentiment_counts": {"neg": 10, "neu": 3, "pos": 2}, "top_category": "livros", "usuarios_com_receita": 6}

$ curl -s -i -X POST http://localhost:8000/health
HTTP/1.1 405 Method Not Allowed
Allow: GET

{"erro": "método POST não permitido em /health"}

$ curl -s -i http://localhost:8000/nao-existe
HTTP/1.1 404 Not Found

{"erro": "caminho não encontrado: /nao-existe"}
```

Em Python:

```python
import json, urllib.request
with urllib.request.urlopen("http://localhost:8000/top-categorias") as resposta:
    for item in json.load(resposta):
        print(item["rank"], item["category"], item["pct_share"] + "%")
```

## Testes

`tests/test_api.py` sobe a API num processo separado via `./run.sh api`, numa porta livre, e verifica:

- se `/health` fica pronto em menos de 30 s;
- o formato e a ordenação de cada endpoint, conferidos contra os CSVs de origem;
- os erros 404 (caminho e categoria) e 405 (com o cabeçalho `Allow`);
- 100 requisições disparadas por 20 clientes simultâneos, todas com resposta 200;
- se a API termina com erro quando os arquivos de entrada não existem.
