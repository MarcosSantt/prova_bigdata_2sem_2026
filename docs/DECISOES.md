# Decisões técnicas

Registro das escolhas de cada estágio e da parte de nuvem. Cada entrada traz o
problema, a escolha, as alternativas consideradas, o motivo, as limitações e o
que mudaria em outro cenário. Os números citados foram medidos nos dados da
amostra (`data/amostra`, seed 42) e do dataset em escala (5 M eventos, seed 42).

---

## Ambiente de execução (Dockerfile)

- **Problema:** a correção constrói a imagem a partir do meu `Dockerfile` e roda
  `./run.sh` sem rede. Precisa haver Python 3.10, JDK 17 e as versões exatas de
  `requirements.txt`, e nada pode ser baixado em tempo de execução.
- **Escolha:** imagem base `python:3.10-slim-bookworm`, `openjdk-17-jre-headless`
  e `procps` via `apt`, `pip install -r requirements.txt` numa camada separada
  (cacheada) e o código copiado por último. `run.sh` define `SPARK_LOCAL_IP=127.0.0.1`
  e `SPARK_LOCAL_HOSTNAME=localhost`, e a SparkSession usa `spark.driver.host=127.0.0.1`.
- **Alternativas consideradas:** (a) `python:3.10-slim` sem fixar a distribuição;
  (b) imagem `apache/spark-py` ou `eclipse-temurin:17` com Python instalado à parte.
- **Por que a escolha:** a tag `slim` sem distribuição hoje aponta para o Debian 13
  (trixie), que **não tem mais o pacote `openjdk-17`**. Fixar `bookworm` garante o
  JDK 17 pedido. A imagem do Spark traz outra versão de Python e um Spark
  duplicado (o PySpark do pip já inclui os JARs). O JRE *headless* basta, porque
  não compilamos Java, e deixa a imagem menor que o JDK completo. As variáveis
  de loopback vieram de um erro real: com `docker run --network none`, o nome
  do container não é resolvível e o log4j/Spark registra `UnknownHostException`.
  Forçar o loopback elimina a dependência de DNS.
- **Limitações e riscos:** a imagem depende do espelho do Debian e do PyPI **no
  build** (não na execução). Se o `bookworm` sair de suporte, a base terá de ser trocada.
- **O que mudaria em outro cenário:** num cluster real eu usaria a imagem oficial
  do Spark/EMR, com as dependências pré-empacotadas, e não o modo `local`.

## wordcount

- **Problema:** contar palavras de `titles.txt` (10 linhas na amostra, 250 mil em
  escala) com o paradigma de processamento distribuído do Hadoop, deixando as etapas explícitas.
- **Escolha:** implementação própria de **MapReduce** em Python
  (`src/mercadofacil/estagios/wordcount.py`): (1) *split* da entrada em blocos de
  linhas; (2) `mapper` que emite `(palavra, 1)` com *combiner* local; (3)
  `shuffle` com particionador estável por CRC32 em `R = 2` partições e ordenação
  por chave; (4) `reducer` que soma cada chave. Mappers e reducers rodam em
  processos separados (`ProcessPoolExecutor`).
- **Alternativas consideradas:** (a) Hadoop Streaming com `mapper.py`/`reducer.py`;
  (b) `RDD.flatMap(...).reduceByKey(...)` no Spark; (c) `collections.Counter` direto.
- **Por que a escolha:** o Hadoop Streaming exigiria um Hadoop instalado e
  configurado no container, o que deixa a imagem maior e mais frágil, só para
  processar 215 bytes na amostra. O Spark esconde o *shuffle* dentro do
  `reduceByKey` (e o RDD já é o tema de outro estágio). O `Counter` produziria a
  saída certa, mas sem o paradigma pedido. A implementação própria mostra cada
  fase do modelo. O particionador por CRC32 foi escolhido porque o `hash()` do
  Python muda entre processos (`PYTHONHASHSEED`), o que mandaria a mesma palavra
  para reducers diferentes. O *combiner* reduz o volume do shuffle: na amostra,
  os 30 tokens viram 14 pares antes do shuffle.
- **Limitações e riscos:** não há HDFS, tolerância a falhas nem localidade de dados.
  O shuffle acontece em memória no processo principal, então não escala além da
  RAM de uma máquina.
- **O que mudaria em outro cenário:** com arquivos de dezenas de GB eu levaria o
  mesmo mapper/reducer para o Hadoop Streaming ou para o Spark, num cluster com
  armazenamento distribuído.

## stream

- **Problema:** contar eventos por `event_type` consumindo `events.jsonl` como fluxo, não como lote.
- **Escolha:** **Spark Structured Streaming**. Um produtor publica o arquivo em
  lotes de 20 eventos (`lote-000000.jsonl`, …) num diretório de chegada, e o
  `readStream` com fonte de arquivos e `maxFilesPerTrigger=1` consome um lote
  por micro-lote. A agregação `groupBy("event_type").count()` roda em
  `outputMode("complete")`, com estado mantido entre micro-lotes, checkpoint e
  gatilho `availableNow`. O resultado final é o estado depois do último micro-lote.
- **Alternativas consideradas:** (a) Apache Kafka com produtor e consumidor (ou
  Spark lendo do Kafka); (b) um gerador Python que lê linha a linha e atualiza um contador.
- **Por que a escolha:** o Kafka exige um *broker* (e ZooKeeper/KRaft) rodando
  dentro do container de correção, sem rede, e as bibliotecas `kafka-python` e o
  conector `spark-sql-kafka` não estão em `requirements.txt` (o conector é baixado
  do Maven em tempo de execução, o que não funciona offline). O Structured
  Streaming já está no PySpark 3.5.1 e implementa os conceitos de streaming
  vistos na disciplina: micro-lotes, estado agregado, checkpoint e modos de
  saída. Na amostra os 60 eventos viram 3 micro-lotes. Em escala seriam 250 mil
  lotes de 20 eventos, então o tamanho do lote é um parâmetro.
- **Limitações e riscos:** a fonte de arquivos só simula a chegada contínua. O
  "produtor" escreve tudo antes do consumo começar, e não há particionamento
  nem retenção como num tópico Kafka. Cada micro-lote tem um custo fixo de
  agendamento, o que deixa o estágio mais lento que um lote único.
- **O que mudaria em outro cenário:** em produção, com eventos chegando de
  aplicações web, o Kafka seria a origem e o mesmo `groupBy` em streaming
  consumiria o tópico, possivelmente com janelas de tempo por `ts`.

## NoSQL

- **Problema:** modelar o catálogo (`products.json`, array de 10 produtos na
  amostra e 250 mil em escala) num modelo NoSQL e contar produtos por categoria com uma consulta/agregação.
- **Escolha:** **modelo de documentos**. Cada produto é um documento com `_id =
  product_id`, guardado numa `Colecao` com índice secundário por `category`. A
  contagem é um *pipeline* de agregação no estilo MongoDB:
  `[{"$group": {"_id": "$category", "quantidade": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`.
  *Parser* e *printer* próprios garantem `parse(print(parse(x))) == parse(x)`,
  propriedade testada com `hypothesis` (300 catálogos aleatórios) e com a amostra.
- **Alternativas consideradas:** (a) chave-valor (`product_id → JSON`); (b) colunar
  largo (Cassandra, com tabela por consulta); (c) MongoDB real ou `mongomock`.
- **Por que a escolha:** o catálogo já é uma coleção de objetos JSON
  autocontidos, com os mesmos 5 campos, e a consulta pedida é uma agregação
  por um atributo do documento. Esse é o caso típico do modelo de documentos. No
  chave-valor, contar por categoria exigiria ler todos os valores, porque o
  banco não conhece os atributos. No colunar seria preciso desenhar uma tabela
  por consulta, o que é desproporcional para 5 categorias. Um MongoDB de
  verdade não roda na imagem sem rede, e `pymongo`/`mongomock` não estão em
  `requirements.txt`. Por isso implementei a coleção e o pipeline de agregação.
- **Limitações e riscos:** a coleção fica em memória, sem persistência,
  replicação ou *sharding*, e só os operadores usados (`$match`, `$group`/`$sum`,
  `$sort`) estão implementados.
- **O que mudaria em outro cenário:** com escrita concorrente e milhões de
  produtos eu usaria um MongoDB ou DynamoDB de verdade, com *sharding* por
  `product_id` e índice em `category`.

## RDD

- **Problema:** receita por usuário (soma de `price` das compras), só para quem
  comprou, com a API de baixo nível do Spark.
- **Escolha:** `sc.textFile` → `filter` (linhas vazias) → `map(json.loads)` →
  `filter(purchase)` → `map((user_id, price))` → `reduceByKey(add)` →
  `sortByKey()` → `collect()`. A formatação com 2 casas acontece só na escrita.
- **Alternativas consideradas:** `groupByKey().mapValues(sum)`, ou DataFrame com `groupBy().sum()`.
- **Por que a escolha:** o DataFrame é a API estruturada, que o enunciado exclui.
  Entre as operações de RDD, `reduceByKey` soma dentro de cada partição antes
  do shuffle (*map-side combine*), enquanto `groupByKey` enviaria cada preço
  pela rede. Isso pesa aqui porque só existem **50 usuários possíveis** (1000 a
  1049): em escala, ~500 mil compras se reduzem a no máximo 50 pares por
  partição antes do shuffle. Na amostra, 6 compras resultam em 6 usuários.
- **Limitações e riscos:** o `json.loads` em Python serializa cada linha entre a
  JVM e o Python, o que é bem mais lento que o leitor JSON nativo do DataFrame. A
  soma de `float` pode variar na última casa binária conforme a ordem das
  partições. Isso não afeta as 2 casas decimais, porque os preços têm 2 casas.
- **O que mudaria em outro cenário:** se precisasse de exatidão contábil, eu
  somaria em centavos inteiros ou `Decimal`. Sem a restrição de API, usaria DataFrame.

## SQL

- **Problema:** receita por categoria, juntando `events.parquet` e `products.parquet` por `product_id`.
- **Escolha:** `spark.read.parquet` dos dois arquivos, `createOrReplaceTempView`
  (`events`, `products`) e uma consulta SQL com `JOIN … WHERE event_type =
  'purchase' GROUP BY p.category ORDER BY p.category`.
- **Alternativas consideradas:** a mesma lógica com a DSL de DataFrame
  (`join().groupBy().agg()`), ou ler os JSON em vez dos Parquet.
- **Por que a escolha:** o enunciado pede a agregação em SQL, e o SQL deixa a
  regra legível para quem conhece o modelo dimensional (é a mesma consulta
  usada na gold da nuvem). O Parquet já traz o schema tipado (`product_id`
  inteiro, `price` double), dispensa inferência e permite ler só as colunas
  usadas. Em escala, `events.parquet` tem 84,8 MiB contra 623,7 MiB do
  `events.jsonl`. *Inner join* é a semântica certa: compra de produto que não
  está no catálogo não tem categoria. Na amostra, as compras caem em 3 categorias.
- **Limitações e riscos:** com só 5 categorias, o `GROUP BY` concentra os dados
  em poucas chaves. Em escala o Spark resolve com agregação parcial antes do
  shuffle, mas o *join* com 250 mil produtos poderia virar *broadcast* explícito.
- **O que mudaria em outro cenário:** com um catálogo muito maior e eventos
  particionados, eu filtraria por partição de data antes do *join*.

## ML

- **Problema:** prever `converteu` com `price`, `price_ratio` e `user_bucket`, com
  a configuração fixada (árvore de decisão, `random_state=42`, 30% de teste).
- **Escolha:** pandas para ler o Parquet e scikit-learn `DecisionTreeClassifier`
  exatamente como especificado. A acurácia é arredondada com `round(x, 4)`.
- **Alternativas consideradas:** Spark MLlib (`DecisionTreeClassifier` do `pyspark.ml`);
  incluir `event_type_idx` como feature.
- **Por que a escolha:** a especificação fixa o scikit-learn e a função
  `train_test_split`. O MLlib usa outro algoritmo de divisão e outra semente,
  e não reproduziria o resultado. Com 60 linhas na amostra (5 M em escala, cerca
  de 120 MB em memória), o pandas é suficiente. `event_type_idx` fica de fora
  porque é o próprio rótulo codificado (vazamento, discutido em `analise.md`).
- **Limitações e riscos:** com 60 linhas o conjunto de teste tem 18 exemplos,
  então cada erro muda a acurácia em ~5,6 pontos. A árvore sem poda decora o
  treino. A avaliação crítica, com linha de base, está em `analise.md`.
- **O que mudaria em outro cenário:** para treinar sobre os 5 M de eventos
  inteiros, eu usaria amostragem estratificada ou o MLlib distribuído e métricas
  adequadas a classes desbalanceadas (só ~10% de compras).

## NLP

- **Problema:** contar tokens e classificar o sentimento de cada review por léxico fixo.
- **Escolha:** `str.split()` para tokenizar, conjuntos (`frozenset`) com os léxicos
  positivo e negativo, contagem por comparação exata e a regra pos/neg/neu do
  enunciado. Implementado em Python puro, linha a linha.
- **Alternativas consideradas:** Spark (`split` + `explode` + junção com o léxico);
  NLTK/spaCy com normalização (minúsculas, acentos, lematização).
- **Por que a escolha:** a regra do contrato é a contagem exata de tokens
  separados por espaço, e qualquer normalização mudaria o resultado esperado.
  São 15 reviews na amostra (1,25 M em escala, 143,5 MiB), que uma leitura
  em fluxo linha a linha processa sem carregar o arquivo inteiro. NLTK e spaCy
  não estão em `requirements.txt` e precisariam de modelos baixados da internet.
- **Limitações e riscos:** o léxico não trata negação (`nao recomendo` soma +1 e
  -1). Detalhes em `analise.md`.
- **O que mudaria em outro cenário:** com textos livres de verdade, eu usaria um
  modelo treinado (por exemplo, regressão logística sobre TF-IDF) calibrado com o `rating`.

## DW

- **Problema:** ranquear as 5 categorias de maior receita a partir de `revenue_by_category.csv`.
- **Escolha:** leitura com `csv.DictReader`, receita como `Decimal`, ordenação por
  `(-receita, categoria)`, corte nos 5 primeiros e `rank` sequencial a partir de 1.
- **Alternativas consideradas:** Spark SQL com `ROW_NUMBER() OVER (ORDER BY revenue DESC, category)`;
  pandas `sort_values`.
- **Por que a escolha:** a entrada tem no máximo 5 linhas (3 na amostra). Subir
  uma JVM levaria segundos para ordenar 3 números. `Decimal` compara as receitas
  exatamente como estão escritas no CSV, então empates como `10.00 = 10.00` são
  detectados sem erro de ponto flutuante, e a regra de desempate por categoria
  vale de verdade (há teste com empate). O caso de menos de 5 categorias é
  tratado naturalmente pelo corte `[:5]`.
- **Limitações e riscos:** depende do formato de 2 casas do CSV anterior. O
  modelo dimensional completo está em `docs/modelo-dimensional.md` e não neste estágio.
- **O que mudaria em outro cenário:** no DW real, o ranking seria uma consulta
  sobre a tabela fato (`fato_eventos` × `dim_produto`).

## visualização

- **Problema:** calcular `pct_share` de cada categoria do top 5 para o dashboard.
- **Escolha:** `pct_share = revenue / soma(revenue) × 100`, em `float` e na
  ordem de operações do enunciado, formatado com `f"{x:.2f}"`. Os gráficos de
  `docs/visualizacao.md` são gerados por um script separado com matplotlib.
- **Alternativas consideradas:** calcular com `Decimal` e arredondamento
  `ROUND_HALF_UP`; gerar os gráficos dentro do estágio.
- **Por que a escolha:** a fórmula e a formatação do enunciado são exatamente
  `f"{x:.2f}"` sobre a divisão, então reproduzir essa conta evita diferenças de
  arredondamento em casos limítrofes. Gerar gráficos no estágio colocaria uma
  dependência (matplotlib) fora de `requirements.txt` no caminho avaliado.
- **Limitações e riscos:** a soma das participações arredondadas pode dar 99,99
  ou 100,01. Na amostra, 48,76 + 37,42 + 13,83 = 100,01.
- **O que mudaria em outro cenário:** num BI de verdade, o percentual seria uma
  medida calculada pela ferramenta sobre a tabela gold.

## pipeline integrado

- **Problema:** rodar todos os estágios a partir do diretório bruto e gerar `pipeline_summary.json`.
- **Escolha:** orquestrador em Python que chama as funções `executar()` dos
  próprios estágios, em ordem, num diretório temporário: wordcount, stream, nosql,
  rdd, sql → dw → viz, ml e nlp. Uma única SparkSession é reaproveitada pelos
  estágios Spark. A opção extra `--artefatos <dir>` mantém as saídas
  intermediárias (usadas pela API).
- **Alternativas consideradas:** chamar `./run.sh` de cada estágio como subprocesso;
  usar um orquestrador (Airflow, Make).
- **Por que a escolha:** subprocessos iniciariam a JVM 4 vezes (stream, rdd,
  sql, além do pipeline). Reaproveitar a sessão economiza esse tempo e garante
  que o resumo usa **o mesmo código** dos estágios isolados. Airflow
  seria uma dependência pesada, fora de `requirements.txt`, para um DAG linear de 9 passos.
- **Limitações e riscos:** a execução é sequencial e, se um estágio falha, o
  pipeline inteiro falha (código 1), sem retomada parcial.
- **O que mudaria em outro cenário:** com execução diária em produção, o DAG iria
  para um orquestrador com retentativas, paralelismo entre ramos independentes
  (ml e nlp não dependem do Spark) e alertas.

## api

- **Problema:** expor os resultados por HTTP, como serviço em processo próprio
  que atende clientes concorrentes, rodando no container sem rede.
- **Escolha:** `http.server.ThreadingHTTPServer` da biblioteca padrão, com uma
  *thread* por requisição. Os dados são carregados uma vez em estruturas
  imutáveis (tuplas e `MappingProxyType`), o roteamento é manual e os erros
  404/405 respondem em JSON.
- **Alternativas consideradas:** FastAPI + Uvicorn; Flask; servidor assíncrono com `asyncio`.
- **Por que a escolha:** FastAPI, Uvicorn e Flask não estão em `requirements.txt`,
  e a correção instala exatamente essas versões. Uma dependência a mais poderia
  ser considerada um ambiente diferente do pedido. A API só lê dados pequenos
  já em memória, então o gargalo é a rede e não a CPU. Uma *thread* por
  requisição atende clientes simultâneos sem bloqueio (testado com 100
  requisições de 20 clientes), e como nada é escrito não há condição de corrida.
  O servidor sobe em menos de 1 s, contra o limite de 30 s.
- **Limitações e riscos:** não há validação automática de schema, documentação
  OpenAPI, TLS nem limite de conexões. Uma *thread* por conexão não serviria
  para milhares de conexões simultâneas.
- **O que mudaria em outro cenário:** numa API pública eu usaria FastAPI atrás de um
  servidor ASGI com vários *workers* e um *proxy* reverso, lendo da gold no Athena ou num banco.

---

## Nuvem (AWS)

### Alternativa ao recurso bloqueado para criar o bucket

- **Problema:** criar um bucket S3 privado pelo Terraform, que seja esvaziado e
  removido no `destroy`, sabendo que `aws_s3_bucket` é bloqueado por SCP no Learner Lab.
- **Escolha:** declarar o bucket num **template do CloudFormation**, criado pelo
  Terraform com `aws_cloudformation_stack` (bloqueio de acesso público, criptografia
  AES256 e `BucketOwnerEnforced`). O esvaziamento usa um `terraform_data`
  dependente da stack, com provisionador `local-exec` de destroy (`aws s3 rm --recursive`).
  Como depende da stack, ele é destruído **antes** dela, e o bucket já está vazio
  quando o CloudFormation o apaga.
- **Alternativas consideradas:** (a) criar o bucket pela AWS CLI num `local-exec`
  de criação; (b) provider `awscc` (Cloud Control API, `awscc_s3_bucket`); (c)
  criar o bucket à mão no console e importá-lo.
- **Por que a escolha:** com CLI em `local-exec`, o bucket não fica no estado do
  Terraform (sem *drift detection*, sem `outputs` confiáveis). O `awscc` é um
  segundo provider, numa versão que eu não poderia testar previamente contra
  as SCPs do Lab. Criar à mão quebra a reprodutibilidade. O CloudFormation é
  liberado no Learner Lab, o bucket vira um recurso gerenciado (a stack) com
  `outputs` consumidos pelos outros recursos, e o `apply` real confirmou a
  criação (28 s, `aws-lab/evidencias/02_terraform_apply.txt`).
- **Limitações e riscos:** o provisionador de destroy exige a AWS CLI e
  credenciais válidas na máquina que roda o `terraform destroy`. Mudanças de
  propriedades do bucket passam pelo CloudFormation (atualização da stack).
- **O que mudaria em outro cenário:** numa conta sem a SCP, eu usaria
  `aws_s3_bucket` com `force_destroy = true` e os recursos auxiliares (`aws_s3_bucket_public_access_block` etc.).

### Definição e propósito de cada camada (raw, silver, gold)

- **Problema:** organizar o data lake para separar o dado original, o dado
  confiável e o dado pronto para o negócio.
- **Escolha:**
  - `raw/`: os arquivos do gerador **sem alteração** (6 formatos, 892,8 MiB), a fonte
    da verdade que permite reprocessar tudo;
  - `silver/`: Parquet tipado, validado e deduplicado (eventos particionados por
    `ano/mes`), mais `quarentena/` com os rejeitados e o motivo;
  - `gold/`: tabelas agregadas para perguntas de negócio, as únicas catalogadas
    pelo crawler e expostas no Athena.
- **Alternativas consideradas:** duas camadas só (raw → tabelas finais), ou
  sobrescrever a raw com o dado limpo.
- **Por que a escolha:** sem a silver, cada tabela gold repetiria as regras de
  limpeza e poderia aplicá-las de forma diferente. Sobrescrever a raw impediria
  corrigir uma regra errada. A separação também tem efeito de custo: as
  consultas de negócio leem a gold (KB) ou a silver em Parquet, e não os 623,7 MiB de JSON.
- **Limitações e riscos:** os dados ficam duplicados (raw + silver), e a gold é
  sobrescrita a cada execução (sem histórico de versões).
- **O que mudaria em outro cenário:** com cargas incrementais diárias, eu
  gravaria por partição de data (`overwrite` dinâmico) e usaria um formato de
  tabela com transações (Iceberg/Delta).

### Regras de validação da silver e tratamento dos rejeitados

- **Problema:** garantir tipos, nulos, domínio, preços e unicidade, sem perder registros.
- **Escolha:** leitura com todos os campos como texto, regras explícitas em ordem
  (primeira violada = motivo), deduplicação por `event_id` só entre válidos e
  quarentena em JSON com linha original, motivo e data. Detalhes em `aws-lab/REGRAS_SILVER.md`.
- **Alternativas consideradas:** `mode=DROPMALFORMED` do leitor JSON do Spark;
  inferência de schema seguida de `dropna()`.
- **Por que a escolha:** `DROPMALFORMED` e `dropna()` descartam em silêncio. Não
  dá para saber quanto se perdeu nem por quê. Ler como texto permite distinguir
  "campo ausente" de "campo com tipo errado". Um teste com registros inválidos
  revelou que, no Spark 3.5, `from_json` devolve uma *struct* com campos nulos
  para JSON malformado, e não nulo. Por isso a detecção usa `get_json_object`.
- **Limitações e riscos:** a regra de integridade referencial depende de os
  produtos serem processados antes. A deduplicação por janela gera um shuffle
  de todos os eventos por `event_id`.
- **O que mudaria em outro cenário:** com regras mantidas por outra equipe, eu
  usaria uma ferramenta de qualidade de dados declarativa (Glue Data Quality, Great Expectations).

### Escolha das tabelas gold

- **Problema:** ao menos 2 tabelas de negócio, sendo uma a receita por categoria.
- **Escolha:** `receita_por_categoria` (mesma regra do estágio `sql`, com
  número de compras e ticket médio) e `funil_mensal` (views, carrinhos, compras,
  usuários ativos, taxas de conversão entre etapas e receita por ano/mês).
- **Alternativas consideradas:** receita por usuário (espelho do estágio `rdd`);
  sentimento por produto.
- **Por que a escolha:** a receita por categoria responde "onde está o
  dinheiro", e o funil mensal responde "como o consumidor avança e como isso muda
  no tempo". São duas perguntas do problema de negócio que os estágios locais
  não cobrem juntas. Receita por usuário teria só 50 linhas (são 50 usuários) e
  pouco valor analítico. A validação local mostrou que a gold `receita_por_categoria`
  bate exatamente com o estágio `sql` (teste automatizado na amostra).
- **Limitações e riscos:** as tabelas são agregadas e não permitem detalhar
  (por exemplo, receita por categoria e mês) sem voltar à silver.
- **O que mudaria em outro cenário:** com o modelo dimensional implantado, a gold
  seria a tabela fato e as dimensões, e os agregados seriam *views*.

### Tipo e número de workers do job

Ver a seção de custo e dimensionamento em `aws-lab/nuvem.md`, com a medição da
execução real.

### Organização física dos dados comparada no Athena

Ver `aws-lab/nuvem.md`, seção "Organização física dos dados", com os volumes
escaneados e os tempos medidos.
