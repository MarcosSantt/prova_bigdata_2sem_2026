# Regras da camada silver

Este documento descreve as regras que o job `aws-lab/job/etl_mercadofacil.py`
aplica para levar os dados da camada **raw** para a **silver**, e o que
acontece com os registros que não passam.

## Princípios

1. **A raw não é alterada.** O job só lê `raw/`. Assim qualquer regra pode ser
   corrigida e o processamento refeito a partir do dado original.
2. **Leitura "tudo como texto".** As linhas de `events.jsonl` e `reviews.jsonl`
   são lidas como texto e interpretadas com um schema em que **todos os campos
   são `string`**. Se o Spark inferisse os tipos, um `user_id` como `"abc"` viraria
   nulo em silêncio, ou a coluna inteira mudaria de tipo. Lendo como texto, a
   conversão de tipo é feita por regra explícita, e a falha vira um motivo de
   rejeição registrado.
3. **Primeira regra violada = motivo.** As regras são avaliadas na ordem das
   tabelas abaixo. O registro rejeitado leva **um** motivo, o da primeira regra
   que falhou. Isso deixa a contagem por motivo inequívoca (cada rejeitado conta uma vez).
4. **Nada é descartado em silêncio.** Todo registro de entrada termina na
   silver **ou** em `quarentena/<tabela>/`, com a linha original
   (`registro_original`), o `motivo` e a `data_processamento` (UTC). Então
   `válidos + rejeitados = linhas lidas`.
5. **Deduplicação por último.** A checagem de duplicata só considera registros
   que já passaram em todas as outras regras. Assim uma cópia inválida não
   "ganha" de uma válida.

## Eventos (`raw/events.jsonl` → `silver/events/`)

| Ordem | Motivo na quarentena | Regra | Por quê |
|---|---|---|---|
| 1 | `json_invalido` | A linha não é um objeto JSON válido | Linha truncada ou corrompida não pode ser interpretada |
| 2 | `event_id_nulo` | `event_id` nulo ou vazio | Sem chave não há deduplicação nem rastreabilidade |
| 3 | `user_id_invalido` | `user_id` nulo ou não inteiro (`^-?[0-9]+$`) | A receita por usuário depende de um identificador inteiro |
| 4 | `product_id_invalido` | `product_id` nulo ou não inteiro | Necessário para a junção com o catálogo |
| 5 | `event_type_fora_do_dominio` | `event_type` fora de {`view`, `add_to_cart`, `purchase`} | O funil só tem essas três etapas; outro valor (ex.: `refund`) distorceria as contagens |
| 6 | `preco_invalido` | `price` nulo, não numérico, `NaN`, `≤ 0` ou `> 1.000.000` | Preço zero/negativo ou absurdo distorce a receita; o catálogo vai de 10 a 500 e o evento varia ±10% |
| 7 | `ts_invalido` | `ts` nulo, não inteiro ou `≤ 0` | Sem data não há partição por ano/mês nem análise temporal |
| 8 | `produto_inexistente` | `product_id` não existe na silver de produtos | Integridade referencial: um evento sem produto não entra na receita por categoria |
| 9 | `duplicado:event_id` | Mesmo `event_id` de outro registro válido | Mantém-se o de **menor `ts`** (primeira ocorrência); empate pela linha original, para ser determinístico |

**Tipagem e organização da silver de eventos:** `event_id string`,
`user_id bigint`, `product_id bigint`, `event_type string`,
`price double` (arredondado a 2 casas), `ts bigint`, `event_time timestamp`
(UTC) e as colunas de partição `ano` e `mes`, derivadas de `ts` em UTC. A
gravação é Parquet particionado por `ano/mes`, porque as consultas de funil e
de receita são quase sempre recortadas por período.

## Produtos (`raw/products.json` → `silver/products/`)

O arquivo é um array JSON, lido com `multiLine` e todos os campos como texto.

| Ordem | Motivo | Regra |
|---|---|---|
| 1 | `product_id_invalido` | `product_id` nulo ou não inteiro |
| 2 | `category_nula` | `category` nula ou vazia (a categoria é a dimensão principal da gold) |
| 3 | `brand_nula` | `brand` nula ou vazia |
| 4 | `preco_invalido` | `price` nulo, não numérico, `≤ 0` ou `> 1.000.000` |
| 5 | `title_nulo` | `title` nulo ou vazio |
| 6 | `duplicado:product_id` | `product_id` repetido (mantém-se um, de forma determinística) |

Padronização: `category` em minúsculas e sem espaços nas pontas, `price`
arredondado a 2 casas. Os produtos são validados **antes** dos eventos e das
reviews, porque são usados na regra de integridade referencial.

## Reviews (`raw/reviews.jsonl` → `silver/reviews/`)

| Ordem | Motivo | Regra |
|---|---|---|
| 1 | `json_invalido` | Linha não é objeto JSON |
| 2 | `review_id_nulo` | `review_id` nulo ou vazio |
| 3 | `product_id_invalido` | `product_id` nulo ou não inteiro |
| 4 | `rating_fora_da_escala` | `rating` não inteiro ou fora de 1 a 5 |
| 5 | `texto_nulo` | `text` nulo ou vazio (não há o que analisar no NLP) |
| 6 | `produto_inexistente` | `product_id` não existe na silver de produtos |
| 7 | `duplicado:review_id` | `review_id` repetido |

## Quarentena

- Local: `s3://<bucket>/quarentena/{events,products,reviews}/`, em JSON Lines.
- Colunas: `registro_original` (a linha como chegou, ou o objeto serializado no
  caso dos produtos), `motivo` e `data_processamento`.
- As contagens por motivo são impressas no log do job (CloudWatch) a cada execução.

## Como as regras foram verificadas

- **Teste automatizado** (`tests/test_job_glue.py`): monta uma raw de teste com um
  registro inválido para cada regra de eventos, produtos e reviews (dados escritos
  à mão, separados do dataset da prova), roda o job localmente e confere se
  cada registro foi parar na quarentena com o motivo esperado, se a silver ficou
  tipada e particionada, e se a deduplicação manteve a primeira ocorrência.
- **Dataset em escala:** o gerador produz dados consistentes, então a execução
  sobre os 5 milhões de eventos não deve rejeitar nada. O resultado real dessa
  execução está registrado em `aws-lab/nuvem.md`.
