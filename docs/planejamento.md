# Planejamento

## Problema de negócio
- Quem: gestores comerciais da MercadoFacil
- Decisão: onde investir e quais categorias destacar
- Precisam saber: quais categorias geram receita + como os clientes as avaliam
- Obstáculo: eventos, catálogo e reviews ficam em arquivos separados;
  ninguém cruza receita com categoria e avaliação

## Objetivos
1. API responde em até 30 s → gestor consulta receita e ranking na hora
2. Glue ≤ 10 min com 2 × G.1X → escala na nuvem com o mínimo de DPUs
3. Máx. 5% de rejeição na silver (meta inicial) → acima disso a receita fica distorcida

## Dados e fontes
- events (JSONL/Parquet): cada interação do cliente (view, add_to_cart, purchase) com preço e horário
- products (JSON/Parquet): catálogo com categoria, marca, preço e título
- reviews (JSONL): avaliação do cliente, nota 1–5 + texto
- titles (TXT): títulos dos produtos em texto livre
- features (Parquet): eventos transformados em variáveis numéricas + rótulo "converteu",
  base do modelo que prevê se um evento vira compra
- Origem: gerador determinístico (seed 42), amostra local + escala na AWS

## Ferramentas de Big Data
- MapReduce: Python puro, map/shuffle/reduce explícitos
- Streaming: Spark Structured Streaming
- NoSQL: modelo de documentos
- Spark RDD e SQL: exigidos pelo enunciado
- ML: scikit-learn, árvore de decisão
- API: FastAPI → rotas, erros e concorrência prontos
- AWS: Terraform + S3 + Glue 4.0 + crawler + Athena

## Arquitetura
- Origem: gerador → arquivos
- LOCAL (Docker): run.sh → estágios → CSV/JSON → API (FastAPI) → gestor
- NUVEM (Learner Lab): S3 raw → Glue (silver + quarentena) → gold → crawler → Athena
- Imagem: docs/img/arquitetura.png

## Riscos
- Sentimento só no total, não por categoria
- Prazo e tempo disponível
- Limites do Learner Lab (sessão de ~4 h, credenciais, SCPs)
  → destroy a cada sessão; a base da nota B não depende da AWS

## Cronograma
1. Planejamento + commit ........................ 08/12/2026
2. Dockerfile + run.sh .......................... 08/12/2026
3. Estágios simples (wordcount, nlp, ml, nosql) . 08/12/2026
4. Estágios Spark (stream, rdd, sql) + dw, viz .. 08/12/2026
5. Pipeline + API ............................... 08/12/2026
6. AWS (Terraform, job, evidências) ............. 09/12/2026
7. Documentação final + revisão do desenho ...... 09/12/2026