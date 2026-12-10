# Visualização

Os gráficos foram gerados por `scripts/graficos.py` (matplotlib) a partir de
resultados reais:

- **dataset em escala:** tabelas gold `receita_por_categoria` e `funil_mensal`,
  produzidas pelo Glue Job sobre os 5 milhões de eventos e baixadas de
  `s3://<bucket>/gold/` para `aws-lab/resultados/gold/`;
- **amostra:** `dashboard_dataset.csv`, saída do estágio `viz`
  (`docs/resultados/amostra/`).

Decisões comuns aos gráficos: uma única série por gráfico, numa única cor
(azul), para que a cor não sugira uma categoria "melhor" que outra. Grade
discreta, rótulos de valor só onde ajudam a leitura (no máximo 5 barras) e
números no formato brasileiro (vírgula decimal). Nenhum gráfico usa dois eixos y.

Para regenerar:

```bash
pip install matplotlib==3.8.4   # só para a documentação; fora do ambiente avaliado
python scripts/graficos.py
```

---

## Gráfico 1 — Quais categorias geram mais receita?

![Receita por categoria no dataset em escala](img/receita_por_categoria_escala.png)

**Leitura:** a receita está distribuída de forma quase uniforme entre as 5
categorias. A maior (casa, R$ 25,77 mi, 20,2%) supera a menor (esporte, R$ 25,08
mi, 19,7%) em só 2,8%, então nenhuma categoria concentra o faturamento em escala.
Isso contrasta com a amostra (gráfico 4), onde livros sozinha tinha 48,8%.

**Por que barras horizontais:** a pergunta compara uma grandeza (receita) entre
categorias nominais, e o comprimento de barras com base em zero é a codificação
que o olho compara com mais precisão. A orientação horizontal deixa os nomes
legíveis sem rotação, e a ordenação decrescente mostra o ranking (mesma
ordem do estágio `dw`). Uma pizza esconderia diferenças de 0,1 ponto
percentual, que aqui são justamente a informação. O eixo começa em zero de
propósito: um eixo cortado exageraria visualmente a diferença de 2,8%.

## Gráfico 2 — Como os consumidores percorrem o funil de conversão?

![Funil de conversão no dataset em escala](img/funil_conversao_escala.png)

**Leitura:** de 3.002.011 visualizações, 1.497.651 viram adição ao carrinho
(49,9%) e 500.338 viram compra (33,4% dos carrinhos). A maior perda acontece
entre ver e colocar no carrinho, então é ali que uma ação de produto (por exemplo,
melhorar a página do produto) teria mais impacto absoluto.

**Por que barras horizontais em ordem de etapa:** o funil é uma sequência de
etapas com contagens decrescentes. Barras alinhadas à esquerda, na ordem do
processo, mostram ao mesmo tempo o volume de cada etapa e a perda entre elas, e
os rótulos trazem a taxa de passagem de uma etapa para a seguinte. Evitei o
gráfico de "funil" em trapézios centralizados porque ele não tem linha de base
comum, e o leitor acaba comparando larguras centralizadas, que são menos precisas.

## Gráfico 3 — Como a receita se comporta ao longo do tempo?

![Receita mensal no dataset em escala](img/receita_mensal_escala.png)

**Leitura:** a receita mensal oscila em torno de R$ 1,118 mi, sem tendência de
crescimento nem queda ao longo de 9,5 anos. As quedas recorrentes no início de
cada ano são **fevereiro**: os 5 piores meses da série são todos fevereiros
(o pior, fev/2025, teve R$ 991.905,87). A média de fevereiro (R$ 1,034 mi) fica
8% abaixo da dos outros meses (R$ 1,126 mi), proporção próxima da diferença de
dias (28 contra 30–31). Ou seja, a "sazonalidade" é um efeito de calendário: o gerador
produz um evento por minuto, e a receita acompanha o número de dias do mês.

**Por que linha:** é uma grandeza contínua ao longo do tempo, com 114 pontos.
A linha mostra tendência e padrões repetidos melhor que 114 barras. A linha
tracejada da média dá a referência para "acima/abaixo do normal". Aqui o eixo
y **não** começa em zero, e isso está escrito no subtítulo: o objetivo é ver a
variação mês a mês (±10%), que ficaria achatada numa escala de zero a R$ 1,2 mi. O
último mês (jul/2033) foi excluído porque é parcial (o gerador termina no
evento 5.000.000, em 04/07/2033) e apareceria como uma queda falsa.

## Gráfico 4 — Qual a participação de cada categoria no top da amostra (estágio `viz`)?

![Participação na receita da amostra](img/participacao_amostra.png)

**Leitura:** na amostra, livros responde por 48,76% da receita do ranking,
eletrônicos por 37,42% e moda por 13,83%. Só 3 categorias aparecem porque as 6
compras da amostra caíram em produtos dessas categorias. Com 6 compras, uma única
compra a mais muda a participação em mais de 10 pontos, então essa
concentração é efeito do tamanho da amostra (compare com o gráfico 1).

**Por que barras horizontais com o percentual:** é o dataset produzido pelo
estágio `viz` (`pct_share`) exatamente como a API o entrega em `/top-categorias`.
Barras com base em zero e o rótulo com percentual e valor permitem ler a
participação e a receita absoluta ao mesmo tempo, o que uma pizza só
faria com legenda e sem precisão.
