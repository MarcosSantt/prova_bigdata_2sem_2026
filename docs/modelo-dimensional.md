# Modelo dimensional da MercadoFacil

Proposta de Data Warehouse para as perguntas analíticas da MercadoFacil (receita,
funil de conversão, comportamento no tempo, avaliações). O DDL completo e a
consulta analítica estão em [`modelo-dimensional.sql`](modelo-dimensional.sql).

## 1. Processo de negócio e abordagem

Segui a modelagem de Kimball em quatro passos: escolher o processo de negócio,
declarar o grão, identificar as dimensões e identificar os fatos. Há **dois
processos** com dados disponíveis:

1. **Interação com o catálogo** (`events`): visualizar, adicionar ao carrinho e comprar;
2. **Avaliação de produtos** (`reviews`): nota e texto escritos pelo cliente.

Cada processo vira uma tabela fato, e os dois compartilham a dimensão de
produto (**dimensão conformada**). O resultado é uma constelação de duas
estrelas.

```
                 dim_tempo        dim_usuario
                      \              /
  dim_tipo_evento --- fato_eventos ---- dim_produto ---- fato_avaliacoes --- dim_sentimento
```

## 2. Grão

| Fato | Grão declarado | Por quê |
|---|---|---|
| `fato_eventos` | **Um evento de interação** (view, add_to_cart ou purchase) de um usuário com um produto num instante | É o nível mais detalhado da origem (1 linha de `events`). Com ele é possível responder qualquer agregação (por dia, hora, usuário, categoria, etapa do funil) sem voltar à raw. Um grão agregado (por exemplo, receita por categoria e dia) impediria o funil por usuário e o cálculo de conversão |
| `fato_avaliacoes` | **Uma avaliação** de um produto | É o grão da origem (1 linha de `reviews`). As reviews não têm data nem usuário, então esse fato não pode se ligar a `dim_tempo` nem a `dim_usuario` |

Mantive os dois processos em **fatos separados** porque eles têm grãos
diferentes: um evento não é uma avaliação. Uma tabela única ficaria cheia de
colunas nulas e levaria a somas erradas (por exemplo, repetir a nota a cada evento).

## 3. Dimensões e chaves

Todas as dimensões usam **chave substituta inteira** (`sk_*`), gerada no
carregamento, e guardam a chave natural da origem como atributo.

| Dimensão | Chave substituta | Chave natural | Atributos | Justificativa |
|---|---|---|---|---|
| `dim_tempo` | `sk_tempo` (AAAAMMDD) | `data` | ano, trimestre, mês, nome do mês, dia, dia da semana, fim de semana | Os 5 M eventos cobrem 9,5 anos (cerca de 3.470 dias). A dimensão de calendário evita funções de data em cada consulta e permite agrupar por trimestre ou dia da semana. A chave AAAAMMDD é legível e ordenável. A **hora** fica no fato (`hora`), para não criar uma dimensão de 24 linhas nem multiplicar a de calendário por 24 |
| `dim_produto` | `sk_produto` | `product_id` | título, marca, categoria, preço de catálogo, `valido_de`, `valido_ate`, `versao_atual` | **SCD tipo 2**: se um produto mudar de categoria ou de preço, uma nova versão é criada e os eventos antigos continuam ligados à versão vigente na época. Por isso a chave natural não serve como chave primária |
| `dim_usuario` | `sk_usuario` | `user_id_hash` | `user_bucket`, `primeira_compra` | O `user_id` é dado pessoal (LGPD, ver `fundamentos.md`). No DW ele entra **pseudonimizado** (HMAC-SHA256 com chave secreta). Com só 50 usuários, um hash sem chave seria revertido por força bruta |
| `dim_tipo_evento` | `sk_tipo_evento` | `event_type` | `etapa_funil` (1–3), `gera_receita` | Dimensão pequena, mas dá ordem ao funil e diz quais eventos geram receita, sem espalhar `CASE` pelas consultas |
| `dim_sentimento` | `sk_sentimento` | `sentimento` | descrição | Saída do estágio `nlp` (neg/neu/pos) como dimensão de análise das avaliações |

`event_id` e `review_id` ficam nos fatos como **dimensões degeneradas**:
identificam a transação, mas não têm atributos próprios. Elas são a chave
primária do fato e garantem a deduplicação (a mesma regra da silver).

## 4. Medidas

| Fato | Medida | Tipo de aditividade | Observação |
|---|---|---|---|
| `fato_eventos` | `quantidade` | aditiva | Sempre 1. Somada, conta eventos por qualquer combinação de dimensões |
| | `valor_receita` | aditiva | `preco_evento` quando o evento é `purchase`, 0 nos demais. Guardar a receita já filtrada deixa `SUM(valor_receita)` correto em qualquer corte, sem lembrar de filtrar o tipo |
| | `preco_evento` | semi-aditiva | Preço visto no evento (catálogo ±10%). Somar preços de visualizações não tem significado de negócio; média e mínimo/máximo têm |
| | `razao_preco` | não aditiva | `preco_evento / preco_catalogo`, a mesma ideia do `price_ratio` das features. Só faz sentido como média ponderada |
| `fato_avaliacoes` | `quantidade` | aditiva | Conta avaliações |
| | `nota` | não aditiva | Média, distribuição e percentis fazem sentido; soma não |
| | `qtd_tokens` | aditiva | Tamanho do texto (estágio `nlp`) |

As medidas derivadas, como taxa de conversão (`compras / carrinhos`) e ticket médio
(`receita / compras`), **não** são guardadas: são calculadas na consulta a partir
de medidas aditivas. Guardar razões pré-calculadas levaria a médias de médias erradas
quando agregadas.

## 5. Consulta analítica

**Pergunta de negócio:** *"Em cada categoria, quantos carrinhos viram compra,
quanto vale a compra média e o que os clientes dizem dos produtos? Há categoria
que converte bem mas é mal avaliada (ou o contrário)?"*

A pergunta cruza os dois processos. A consulta (no fim de `modelo-dimensional.sql`)
faz um ***drill-across***: agrega cada fato separadamente no mesmo nível
(categoria, atributo da dimensão conformada `dim_produto`) e só então junta os
resultados. Juntar `fato_eventos` com `fato_avaliacoes` diretamente multiplicaria as linhas
(cada evento × cada review do mesmo produto) e inflaria a receita.

**Resultado sobre a amostra.** Para validar o DDL e a consulta,
`scripts/testar_modelo_dimensional.py` carrega `data/amostra` no modelo (SQLite
em memória) e executa a consulta sem alterações:

| categoria | visualizações | carrinhos | compras | % carrinho→compra | receita | ticket médio | avaliações | nota média | % negativas | rank |
|---|---|---|---|---|---|---|---|---|---|---|
| livros | 16 | 7 | 2 | 28,57 | 885,52 | 442,76 | 3 | 2,33 | 66,67 | 1 |
| eletronicos | 16 | 4 | 2 | 50,00 | 679,58 | 339,79 | 5 | 1,60 | 80,00 | 2 |
| moda | 8 | 3 | 2 | 66,67 | 251,16 | 125,58 | 7 | 2,43 | 57,14 | 3 |

**Leitura:** a receita por categoria é idêntica à do estágio `sql`
(885,52 / 679,58 / 251,16), o que confirma que o modelo preserva a regra de
negócio. Livros lidera em receita por causa do ticket médio (R$ 442,76), não da
conversão, que é a menor das três (28,57% dos carrinhos). Eletrônicos combina
conversão intermediária com a pior avaliação (nota 1,60 e 80% de avaliações
negativas), o candidato natural a investigar qualidade de produto ou
atendimento. Os números da amostra são pequenos (2 compras por categoria) e só
ilustram a consulta. A mesma consulta sobre o fato em escala daria a resposta real.

## 6. Relação com o restante do projeto

- O estágio **`dw`** produz o ranking das categorias por receita, que neste modelo
  corresponde a `SUM(valor_receita)` por `dim_produto.categoria` com `RANK()`.
- A **gold** da nuvem (`receita_por_categoria`, `funil_mensal`) são agregados
  que este modelo gera com um `GROUP BY` sobre `fato_eventos`. Num DW implantado,
  elas seriam *views* ou tabelas agregadas derivadas do fato.
- A **silver** já entrega o que o carregamento precisa: tipos validados,
  `event_id` único e integridade referencial com produtos (eventos de produto
  inexistente vão para a quarentena e não geram chave órfã no fato).

## 7. Limitações

- As reviews não têm data nem usuário, então não dá para responder "a nota
  caiu depois de uma mudança de preço?" nem ligar avaliação a compra.
- Não existe sessão nos eventos. O funil é contado por eventos, e não por
  jornada do usuário, então um usuário que vê o mesmo produto 3 vezes conta
  3 visualizações.
- O SCD tipo 2 de produto foi desenhado, mas o gerador não produz mudanças de
  atributo (cada produto tem uma versão só).
