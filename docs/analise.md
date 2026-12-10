# Análise dos resultados

Este documento reúne os resultados obtidos na amostra e em escala, avalia
criticamente o modelo de classificação, relaciona o sentimento calculado com a
nota das avaliações e discute as limitações da abordagem.

**De onde vêm os números:**

- **amostra:** saídas do `./run.sh pipeline` sobre `data/amostra` (seed 42), em
  `docs/resultados/amostra/`;
- **escala (nuvem):** Glue Job e Athena sobre os 5 M eventos (evidências 04, 05 e 07);
- **escala (local):** o script `scripts/analise_resultados.py` roda a mesma
  configuração do estágio `ml` e o léxico do `nlp` sobre os arquivos em escala
  (`docs/resultados/analise_escala.json`), e contagens diretas em pandas sobre
  os Parquet em escala.

## 1. Resultados

| Indicador | Amostra | Escala | Fonte (escala) |
|---|---|---|---|
| Eventos | 60 | 5.000.000 | gerador |
| `event_counts` (view / add_to_cart / purchase) | 40 / 14 / 6 | 3.002.011 / 1.497.651 / 500.338 | Athena (evidência 07) |
| Produtos por categoria | eletronicos 4, livros 3, moda 3 | casa 50.240, eletronicos 50.217, esporte 49.497, livros 49.879, moda 50.167 | `products.parquet` |
| Usuários com receita | 6 | 50 (todos) | `events.parquet` |
| Receita por categoria | livros 885,52; eletronicos 679,58; moda 251,16 | casa 25.766.547,13; eletronicos 25.745.953,17; moda 25.674.345,26; livros 25.315.759,77; esporte 25.076.682,32 | gold (evidência 05) |
| Categoria de maior receita (`top_category`) | livros | casa | gold |
| Participação da 1ª categoria | 48,76% | 20,2% | gold |
| Acurácia do modelo (`ml_accuracy`) | 0,9444 | 0,8112 | `analise_escala.json` |
| `sentiment_counts` (neg / neu / pos) | 10 / 3 / 2 | 416.584 / 416.760 / 416.656 | `analise_escala.json` |
| Palavras mais frequentes nos títulos | premium 4, umbrella 4 | initech 50.505, ultra 50.413 | `titles.txt` |
| Conversão visualização → compra | 15,0% (6 ÷ 40) | 16,67% | Athena |
| Registros rejeitados na silver | — | 0 de 6,5 M | log do job (evidência 04b) |

**O que os resultados mostram:**

1. **A amostra não representa a escala em nada que dependa de contagem
   pequena.** Na amostra, livros concentra 48,76% da receita e só 3 categorias
   aparecem. Em escala as 5 categorias ficam entre 19,7% e 20,2%, e a diferença
   entre a maior e a menor é de 2,8%. Com 6 compras, uma compra a mais ou a menos
   muda o ranking. A amostra serve para validar **regras** (formato, ordenação,
   arredondamento), não para tirar conclusões de **negócio**.
2. **Os dados do gerador são uniformes por construção.** Categorias, marcas,
   adjetivos e usuários são sorteados com probabilidade igual, e o tipo de evento
   com pesos fixos 6 : 3 : 1 (60% / 30% / 10%), exatamente o que aparece em escala
   (60,0% / 30,0% / 10,0%). Não existe "categoria campeã" nem "usuário VIP" a
   descobrir. A receita por usuário vai de R$ 2,46 mi a R$ 2,62 mi entre os 50
   usuários, e a sazonalidade mensal é só o efeito de fevereiro ter menos dias
   (`visualizacao.md`, gráfico 3).
3. **A regra de receita é consistente entre as implementações.** O estágio `sql`
   local e a gold do Glue usam a mesma consulta e dão o mesmo valor na amostra
   (teste automatizado `test_gold_igual_ao_estagio_sql_na_amostra`). Em escala, a
   receita total da gold (R$ 127.579.287,65) é igual à soma das compras na
   tabela de eventos Parquet consultada no Athena.

## 2. Avaliação crítica do modelo de classificação

### 2.1 Linha de base escolhida: classe majoritária

A linha de base é um classificador que **sempre prevê `converteu = 0`**
(`DummyClassifier(strategy="most_frequent")`, treinado e avaliado na mesma
divisão do estágio `ml`).

Escolhi essa linha de base porque o problema é **desbalanceado**: só 10% dos
eventos são compras (6 de 60 na amostra, 500.338 de 5 M em escala). Nesse
cenário, a acurácia de um modelo que não aprendeu nada já é ~90%, e qualquer
número de acurácia só tem significado se superar essa referência. Uma linha de base
aleatória (50%) faria qualquer modelo parecer bom.

### 2.2 Resultados

| Métrica (conjunto de teste) | Amostra (18 linhas) | Escala (1.500.000 linhas) |
|---|---|---|
| Acurácia da árvore (contrato) | **0,9444** | **0,8112** |
| Acurácia da linha de base (sempre 0) | 0,8889 | 0,9000 |
| Matriz de confusão `[[VN, FP], [FN, VP]]` | `[[16, 0], [1, 1]]` | `[[1.200.281, 149.792], [133.479, 16.448]]` |
| Precisão da classe "converteu" | 1,00 | 0,0989 |
| Recall da classe "converteu" | 0,50 | 0,1097 |
| F1 da classe "converteu" | 0,67 | 0,1040 |
| Acurácia no **treino** | 1,0000 | 0,9995 |
| Profundidade / folhas da árvore | 4 / 7 | 143 / 644.969 |

### 2.3 Interpretação

- **Na amostra, o modelo "ganha" da linha de base por um único acerto.** A
  diferença entre 0,9444 e 0,8889 é exatamente 1 dos 18 exemplos de teste (a
  árvore acertou 1 das 2 compras do teste). Com 18 exemplos, cada acerto vale 5,6
  pontos de acurácia, o que não sustenta conclusão nenhuma.
- **Em escala, o modelo é pior que não fazer nada.** A árvore erra mais que a
  regra "nunca converte": 0,8112 contra 0,9000. Ela identifica só 11% das
  compras reais (recall 0,11), e de cada 10 eventos que ela marca como compra só
  1 é compra de verdade (precisão 0,099). Isso equivale ao acaso, já que 10%
  dos eventos são compras.
- **O motivo é *overfitting* sobre ruído.** A árvore, sem limite de profundidade,
  chegou a 143 níveis e 644.969 folhas para 3,5 milhões de exemplos de treino,
  com 99,95% de acerto no treino. Ela decorou combinações de `price`,
  `price_ratio` e `user_bucket` que não se repetem no teste. No gerador, o tipo
  de evento é sorteado **independentemente** do preço e do usuário
  (`rnd.choices(EVENT_TYPES, weights=(6, 3, 1))`), então as três features **não
  carregam informação** sobre a conversão. O resultado correto, nesse caso, é
  não superar a linha de base, e foi o que aconteceu.
- **Conclusão:** a acurácia do contrato (0,9444) cumpre a especificação e é
  reproduzível, mas o modelo **não tem valor preditivo**. Para a MercadoFacil, ele
  não deveria ser usado para decisões (oferta, preço) nesta forma.

### 2.4 Por que `event_type_idx` não pode ser usada como feature

`event_type_idx` é o **próprio tipo do evento codificado em número**
(view, add_to_cart, purchase), e o rótulo `converteu` é definido como "1 se o
evento é `purchase`". Ou seja, `converteu` é uma função determinística de
`event_type_idx`. Usá-la é **vazamento de rótulo** (*target leakage*):

- **Evidência medida:** adicionando `event_type_idx` às features, a mesma árvore
  chega a **acurácia 1,0000** tanto na amostra quanto em escala, e a correlação
  entre `event_type_idx` e `converteu` é 0,78 (amostra) e 0,75 (escala). O
  modelo não aprende comportamento, só lê a resposta.
- **Problema de causalidade e de tempo:** no momento em que a previsão seria
  útil (enquanto o usuário navega, **antes** de comprar), o tipo do evento de
  compra ainda não existe. Uma feature indisponível na hora da previsão não pode
  ser usada no treino, senão o desempenho medido nunca se repete em produção.

### 2.5 O que eu faria para ter um modelo útil

1. **Mudar a unidade de previsão:** prever se uma **sessão** ou um par
   usuário-produto termina em compra, usando só o que aconteceu antes (número de
   visualizações do produto, se já foi ao carrinho, tempo desde a última visita,
   histórico de compras do usuário), sempre calculado com dados anteriores ao instante da previsão.
2. **Controlar a complexidade:** limitar `max_depth` e `min_samples_leaf` e
   escolher os hiperparâmetros por validação cruzada estratificada.
3. **Medir com métricas para classes desbalanceadas:** precisão, recall, F1 e
   AUC-PR da classe positiva, sempre comparadas com a linha de base, e não só a acurácia.
4. **Usar dados com sinal:** num gerador ou em dados reais em que a conversão
   dependa do preço (elasticidade) ou do usuário, o mesmo procedimento mostraria
   se o modelo supera a linha de base.

## 3. Sentimento calculado × `rating`

Tabela cruzada do sentimento calculado pelo léxico (estágio `nlp`) contra a
nota da review:

**Amostra (15 reviews)**

| Sentimento \ rating | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| neg | 5 | 5 | 0 | 0 | 0 |
| neu | 0 | 0 | 3 | 0 | 0 |
| pos | 0 | 0 | 0 | 2 | 0 |

**Escala (1.250.000 reviews)**

| Sentimento \ rating | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| neg | 207.701 | 208.883 | 0 | 0 | 0 |
| neu | 0 | 0 | 416.760 | 0 | 0 |
| pos | 0 | 0 | 0 | 208.363 | 208.293 |

Considerando coerente "neg ↔ rating 1–2", "neu ↔ 3" e "pos ↔ 4–5", a
**concordância é de 100%** nas duas bases: nenhuma review negativa tem nota
alta, e nenhuma positiva tem nota baixa.

**Por que a concordância é perfeita (e por que isso não prova que o léxico é bom):**
o gerador escolhe cada review de um vocabulário de **apenas 9 frases**, 3 de
cada sentimento, e sorteia o `rating` **a partir do sentimento da frase** (4–5
para positivas, 3 para neutras, 1–2 para negativas). As 9 frases foram escritas
com palavras do próprio léxico. Por exemplo, "pessimo quebrou rapido nao
recomendo" tem 3 tokens negativos (`pessimo`, `quebrou`, `nao`) e 1 positivo
(`recomendo`), e é classificada como `neg`. A tabela mede só que o classificador
reconhece as 9 frases, e não que ele generaliza para texto real.

## 4. Limitações da abordagem de sentimento e melhorias

| Limitação | Exemplo concreto | Efeito |
|---|---|---|
| **Negação não é tratada** | "nao recomendo" conta +1 (`recomendo`) e −1 (`nao`) e empata; "nao quebrou" soma −2 e vira `neg` | Inverte ou anula o sentido de frases negadas |
| **Vocabulário fechado** | "produto incrível" ou "chegou atrasado" têm 0 a 0 e viram `neu` | Opiniões fortes com palavras fora da lista caem em neutro |
| **Comparação exata, sem normalização** | "Ótima", "otima!" e "OTIMA" não casam com `otima` | Pontuação, acentos e maiúsculas fazem palavras do léxico serem ignoradas |
| **Intensificadores contados como opinião** | `muito`, `bastante`, `super` e `bem` somam como positivos; "muito ruim" fica 1 a 1 e vira `neu` | Intensificadores deveriam multiplicar a palavra seguinte, não valer por si |
| **Todas as palavras têm peso 1** | `perfeito` vale o mesmo que `bem` | Não há gradação de intensidade |
| **Sarcasmo e contexto** | "excelente quebrou no primeiro dia" empata em 1 a 1 e vira `neu` | Ironia é invisível para contagem de palavras |
| **Contagem bruta favorece textos longos** | um texto longo com 2 positivas e 1 negativa ganha de um curto e muito negativo | Sem normalização pelo tamanho |

**O que eu melhoraria, em ordem de custo:**

1. **Normalizar o texto** antes de comparar: minúsculas, remover acentos e pontuação.
2. **Tratar negação** com uma janela: inverter a polaridade das 2–3 palavras
   seguintes a `nao`, `nunca`, `jamais`.
3. **Pesos e intensificadores:** usar um léxico com intensidade em português
   (por exemplo, o OpLexicon ou o SentiLex-PT) e fazer `muito` e `super`
   multiplicarem a palavra seguinte.
4. **Modelo supervisionado usando o `rating` como rótulo:** a MercadoFacil já tem
   1,25 milhão de reviews com nota. Elas permitem treinar um classificador (por
   exemplo, TF-IDF + regressão logística) e medir a qualidade com validação
   cruzada. Em dados reais, a concordância com a nota seria a métrica de avaliação,
   e não um resultado garantido pela construção dos dados.
