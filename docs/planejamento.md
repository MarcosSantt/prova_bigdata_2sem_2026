# Planejamento do projeto — plataforma de dados da MercadoFacil

> Documento escrito **antes** da implementação, a partir do enunciado e de uma
> primeira inspeção dos dados. Os números marcados como *estimativa* serão
> medidos e substituídos durante a execução. A seção final, **Revisão
> pós-implementação**, registra o que mudou em relação a este plano.

## 1. Problema de negócio

A MercadoFacil é um marketplace que reúne produtos de várias categorias, marcas
e vendedores. A operação gera continuamente eventos de navegação (`view`),
adições ao carrinho (`add_to_cart`) e compras (`purchase`), além do cadastro do
catálogo e das avaliações escritas pelos consumidores. Hoje esses dados chegam
como arquivos brutos (JSON Lines, JSON e Parquet) e não respondem, por si só,
às perguntas que a área de negócio faz com frequência:

- quais categorias geram mais receita e qual a participação de cada uma;
- quais usuários compram e quanto cada um gera de receita;
- como os consumidores avançam no funil view → carrinho → compra;
- o que os consumidores dizem dos produtos (avaliações positivas ou negativas);
- se é possível prever a conversão de um evento a partir de variáveis simples.

O problema, portanto, é construir uma plataforma que transforme esses arquivos
em informação confiável e consultável, e que continue funcionando quando o
volume crescer da amostra (60 eventos) para a escala (5 milhões de eventos) e,
no cenário teórico de custo, para 1 TB por base.

## 2. Objetivos (mensuráveis)

| # | Objetivo | Como será medido |
|---|---|---|
| O1 | Implementar os 11 estágios do contrato (`wordcount` … `api`) | `./run.sh <estágio>` retorna código 0 e grava o arquivo com nome, cabeçalho e ordenação pedidos, para os 11 estágios, dentro do container |
| O2 | Usar a tecnologia de cada tema da disciplina | Cada estágio usa a API ou o paradigma pedido (MapReduce explícito, streaming, NoSQL, RDD, Spark SQL etc.) e a escolha está registrada em `docs/DECISOES.md` |
| O3 | Garantir resultados corretos e reprodutíveis | Testes próprios em `tests/` conferem valores, ordenação e 2 casas decimais contra cálculos independentes; duas execuções seguidas produzem arquivos idênticos (mesmo hash) |
| O4 | Ambiente reproduzível | `docker build` a partir do `Dockerfile` da raiz, com Python 3.10, JDK 17 e as versões de `requirements.txt`, executando os estágios **sem rede** |
| O5 | Servir os resultados por API | `/health` responde em menos de 30 s após o início; todos os endpoints e os erros 404/405 cobertos por testes, incluindo requisições concorrentes |
| O6 | Provisionar a nuvem como código | `terraform fmt -check`, `validate` e `plan` sem erros; `apply` e `destroy` executados no Learner Lab com evidência |
| O7 | Processar o dataset em escala na AWS | Glue Job em `SUCCEEDED` sobre os 5 M eventos, com silver, quarentena e ao menos 2 tabelas gold; gold consultada no Athena |
| O8 | Validar o ETL sem AWS | O mesmo script do Glue roda localmente no container sobre um volume pequeno, com resultado da gold igual ao do estágio `sql` para os mesmos dados |
| O9 | Estimar custo e organização física | `aws-lab/nuvem.md` com custo de ponta a ponta para 1 TB por base e comparação de volume escaneado e tempo entre duas organizações da mesma tabela no Athena |

## 3. Dados e fontes

Todos os dados vêm do gerador determinístico `gerar_dados.py`. Ele não é uma
fonte real, mas reproduz a estrutura de um marketplace: mesma seed e mesmo
volume geram exatamente os mesmos bytes. A amostra (`data/amostra/`, seed 42)
é a base usada na correção e **não será alterada nem regenerada**.

| Conjunto | Formato | Campos | Amostra | Escala (padrão) |
|---|---|---|---|---|
| events | `.jsonl` e `.parquet` | `event_id`, `user_id`, `product_id`, `event_type`, `price`, `ts` | 60 linhas | 5.000.000 linhas |
| products | `.json` (array) e `.parquet` | `product_id`, `category`, `brand`, `price`, `title` | 10 produtos | 250.000 produtos (volume ÷ 20) |
| reviews | `.jsonl` | `review_id`, `product_id`, `rating`, `text` | 15 reviews | 1.250.000 reviews (volume ÷ 4) |
| titles | `.txt` | um título por linha | 10 linhas | 1 linha por produto |
| features | `.parquet` | `event_id`, `price`, `price_ratio`, `event_type_idx`, `user_bucket`, `converteu` | 60 linhas | 5.000.000 linhas |

Observações da primeira inspeção, que influenciam o desenho:

- **Funil:** o gerador sorteia o tipo de evento com pesos 6 : 3 : 1. Na amostra
  há 40 `view`, 14 `add_to_cart` e 6 `purchase` (10% de compras). Em escala
  espera-se a mesma proporção, ou seja, cerca de 500 mil compras.
- **Cardinalidades baixas em algumas dimensões:** só existem 5 categorias,
  5 marcas e 50 usuários possíveis (`user_id` entre 1000 e 1049). Na amostra
  aparecem 39 usuários e apenas 3 categorias (`eletronicos`, `livros`, `moda`),
  então o estágio `dw` terá menos de 5 categorias para ranquear e deve tratar
  esse caso. Em escala, agrupar por categoria ou usuário gera poucas chaves com
  muitas linhas cada, o que favorece pré-agregação local antes do *shuffle*.
- **Tempo:** `ts` começa em 01/01/2024 e avança 60 s por evento. Os 5 M eventos
  cobrem cerca de 9,5 anos, o que permite particionar por ano/mês na nuvem.
- **Volume em disco (estimativa):** cada linha de `events.jsonl` da amostra
  ocupa em média ~129 bytes (7.730 bytes ÷ 60). Para 5 M eventos isso dá
  **cerca de 645 MB** só de eventos em JSON Lines. O tamanho real será medido
  ao gerar a escala e usado nas contas de HDFS e de custo.
- **Vazamento de rótulo:** em `features`, `event_type_idx` é derivado do
  próprio tipo de evento, e `converteu = 1` exatamente quando o evento é
  `purchase`. Por isso essa coluna não entra no modelo (o enunciado já fixa
  as features `price`, `price_ratio` e `user_bucket`).
- **Texto controlado:** as reviews vêm de um vocabulário de 9 frases, e o
  `rating` é sorteado de forma coerente com o sentimento da frase (4–5 para
  positivas, 3 para neutras, 1–2 para negativas). Isso permitirá comparar o
  sentimento calculado com o `rating` em `analise.md`.

## 4. Ferramentas de Big Data (e por que cada uma)

As versões são as de `requirements.txt` (PySpark 3.5.1, pandas 2.2.2,
pyarrow 15.0.2, scikit-learn 1.4.2, pytest 8.2.2, hypothesis 6.168.0). A
justificativa detalhada, com alternativas e limitações, ficará em
`docs/DECISOES.md`. O plano inicial é:

| Estágio / parte | Ferramenta planejada | Por quê |
|---|---|---|
| Ambiente | Docker (`python:3.10-slim` + OpenJDK 17) | A correção constrói a imagem e roda sem rede. Todas as dependências precisam estar na imagem, e o JDK é obrigatório para o Spark |
| `wordcount` | Implementação MapReduce em Python com as fases **map → shuffle/sort → reduce** separadas em funções e mappers em paralelo | O requisito é o paradigma do Hadoop, não um cluster Hadoop. Deixar as fases explícitas mostra o modelo e não depende de HDFS dentro do container |
| `stream` | **Spark Structured Streaming** lendo os eventos em micro-lotes, com agregação acumulada (`outputMode complete`) | Kafka exigiria um broker rodando no container e uma etapa de produção de mensagens. Structured Streaming consome a entrada como fluxo e mantém o estado da contagem entre lotes |
| `nosql` | **Modelo de documentos** (cada produto é um documento; consulta de agregação por `category`) com *parser* e *printer* próprios e teste de *round-trip* com `hypothesis` | O catálogo é naturalmente um documento JSON por produto, e a consulta pedida é um `group by` sobre um atributo do documento |
| `rdd` | **Spark RDD** (`map`, `filter`, `reduceByKey`, `sortByKey`) | É a API de baixo nível pedida. `reduceByKey` combina localmente antes do *shuffle*, o que é importante com apenas 50 chaves de usuário |
| `sql` | **Spark SQL** sobre `events.parquet` e `products.parquet`, com *temp views* e consulta SQL de `JOIN` + `GROUP BY` | API estruturada pedida. O Parquet já traz o schema e permite leitura colunar |
| `ml` | **scikit-learn** `DecisionTreeClassifier`, com a configuração fixada no enunciado | Configuração obrigatória. A análise crítica comparará com uma linha de base (classe majoritária) |
| `nlp` | Tokenização por espaço e **léxico** de sentimento do enunciado | Regra fixada pelo contrato. As limitações (negação, vocabulário fechado) serão discutidas em `analise.md` |
| `dw` / `viz` | Transformações tabulares sobre os CSVs anteriores (Python/pandas) | Entradas pequenas (no máximo 5 linhas). Subir o Spark aqui só adicionaria segundos de JVM sem ganho |
| `pipeline` | Orquestrador em Python que chama os estágios em sequência num diretório temporário e reutiliza uma única `SparkSession` | Evita iniciar a JVM várias vezes e garante que o resumo usa as mesmas funções dos estágios isolados |
| `api` | Servidor HTTP da biblioteca padrão (`ThreadingHTTPServer`), uma *thread* por requisição | Não adiciona dependências fora de `requirements.txt`, sobe em menos de 1 s e atende clientes concorrentes. Os dados são somente leitura e ficam em memória |
| Infraestrutura | **Terraform** com provider `aws` 5.31.0 | Exigido pelo enunciado. Permite recriar e destruir tudo a cada sessão do Learner Lab |
| Armazenamento | **Amazon S3** (prefixos `raw/`, `silver/`, `gold/`, `quarentena/`) | Armazenamento de objetos barato e desacoplado do processamento, base de um *data lake* |
| ETL em escala | **AWS Glue** (`glueetl`, Glue 4.0, PySpark) | Spark gerenciado e sem servidor, que usa a LabRole e não exige um cluster EMR para administrar |
| Catálogo | **Glue Crawler + Glue Data Catalog** | Descobre o schema da gold e o publica como tabelas consultáveis |
| Consulta | **Amazon Athena** | SQL sem servidor sobre o S3, cobrado por volume escaneado. Isso torna visível o efeito do Parquet e do particionamento |
| Gráficos | matplotlib, em script separado dos estágios | Os gráficos são artefatos de documentação e não fazem parte do contrato de `run.sh` |

## 5. Arquitetura

![Desenho de arquitetura](img/arquitetura.png)

Arquivo-fonte editável: [`img/arquitetura.dot`](img/arquitetura.dot) (Graphviz).

**Decisões de desenho:**

1. **Quatro camadas, da esquerda para a direita:** origem → processamento
   local → nuvem → consumo. O desenho segue o caminho do dado e mostra
   **onde cada componente roda**: em cinza o que fica na máquina local, em azul
   o container Docker, em amarelo o Learner Lab e em verde o consumo.
2. **Mesmo gerador, dois destinos.** A amostra alimenta o `run.sh` (corrigido
   pela suíte do professor) e o dataset em escala vai sem alteração para
   `s3://<bucket>/raw/`. Como o gerador é determinístico, os resultados da
   amostra e da escala podem ser comparados com segurança.
3. **`run.sh` como única porta de entrada local.** Cada estágio é isolado e
   lê/grava um único arquivo. `dw` e `viz` são encadeados (consomem a saída do
   anterior), e o `pipeline` executa todos e produz `pipeline_summary.json`.
4. **Camadas raw / silver / gold na nuvem.** *Raw* guarda o dado como chegou
   (permite reprocessar). *Silver* guarda Parquet tipado, deduplicado por
   `event_id` e validado. O que falha nas regras vai para `quarentena/` com o
   motivo, em vez de ser descartado em silêncio. *Gold* guarda as tabelas de
   negócio já agregadas (receita por categoria, com a mesma regra do estágio
   `sql`, e uma segunda tabela, provavelmente o funil por tipo de evento e
   mês). Só a gold é catalogada pelo crawler e consultada no Athena.
5. **O job do Glue também roda localmente.** O script de `aws-lab/job/` receberá
   caminhos de entrada e saída por argumento, para rodar no container sobre um
   volume pequeno. Assim a lógica de silver e gold é testada antes de gastar
   tempo de sessão no Learner Lab.
6. **A API só lê.** Ela consome os arquivos produzidos pelos estágios locais,
   carrega tudo na inicialização e não escreve nada. Por isso uma API em
   *threads* é suficiente e não há risco de condição de corrida na escrita.

## 6. Riscos

| Risco | Probabilidade | Impacto | Mitigação |
|---|---|---|---|
| Diferença de arredondamento (soma de `float` em ordem diferente no Spark) mudar a 2ª casa decimal | Média | Alto (a regra de negócio vale 50% de cada estágio) | Formatar com `f"{x:.2f}"` só no fim; conferir cada estágio contra um cálculo independente em Python puro nos testes |
| A imagem Docker não construir ou o JDK não ser encontrado pelo PySpark | Média | Muito alto (nenhum estágio pontua) | Construir a imagem cedo, fixar `JAVA_HOME` e testar com `docker run --network none` |
| Spark gravar diretório `part-*` em vez de um arquivo único | Alta | Alto | Coletar o resultado (que é pequeno) e gravar um único arquivo com Python; testar o nome do arquivo |
| Tempo de inicialização da JVM somado em cada estágio | Média | Baixo | Configurar `local[*]`, poucas partições de *shuffle* e UI desligada |
| Sessão do Learner Lab expirar (cerca de 4 h) no meio do job ou do crawler | Alta | Médio | Validar o job localmente antes; rodar primeiro com `--volume` pequeno; `terraform destroy` ao fim de cada sessão |
| SCP do Learner Lab bloquear recursos (ex.: `aws_s3_bucket`, criação de IAM) | Certa para `aws_s3_bucket` | Alto | Criar o bucket por um caminho alternativo permitido e justificar em `nuvem.md`; usar a LabRole por ARN, sem criar roles |
| Upload de ~1 GB para o S3 demorar na rede doméstica | Média | Médio | Enviar só os formatos que o job usa e medir o tempo antes da sessão final |
| Versionar credenciais ou `tfstate` por engano | Baixa | Muito alto | `.gitignore` já cobre esses arquivos; conferir `git status` antes de cada commit; mascarar conta e chaves nos prints |
| Evidências sem data/hora visível | Média | Médio | Usar `date` antes de cada comando no terminal e manter o relógio visível no console |

## 7. Cronograma

As fases seguem a ordem de dependência: a parte local precisa funcionar antes
da nuvem, e a documentação de análise depende dos resultados reais.

| Fase | Entregas | Duração estimada | Período planejado |
|---|---|---|---|
| 0. Planejamento | Este documento, desenho de arquitetura, repositório git | 1 dia | 09/12 |
| 1. Ambiente | `Dockerfile`, `run.sh` com despacho dos estágios e tratamento de erros | 1 dia | 10/12 |
| 2. Estágios de lote | `wordcount`, `nosql`, `rdd`, `sql`, `ml`, `nlp` + testes | 2 dias | 10/12 – 11/12 |
| 3. Estágios encadeados | `stream`, `dw`, `viz`, `pipeline` + testes | 1 dia | 12/12 |
| 4. API | `api` + testes de contrato, erros e concorrência; `docs/api.md` | 1 dia | 13/12 |
| 5. Nuvem — código | Terraform (`fmt`, `validate`, `plan`), job Glue com execução local, `REGRAS_SILVER.md` | 2 dias | 14/12 – 15/12 |
| 6. Nuvem — Learner Lab | `apply`, upload, job em `SUCCEEDED`, crawler, Athena, comparação de organização física, `destroy`, evidências | 1–2 sessões de laboratório | 16/12 – 17/12 |
| 7. Documentação | `fundamentos.md`, `modelo-dimensional.md`/`.sql`, `visualizacao.md`, `analise.md`, `nuvem.md`, `DECISOES.md`, `USO_DE_IA.md` | 2 dias | 18/12 – 19/12 |
| 8. Revisão final | Revisão do desenho, seção pós-implementação deste documento, validação completa no container | 1 dia | 20/12 |

O cronograma será ajustado à data de entrega definida pelo professor. As
fases 5 e 7 podem ser adiantadas se a sessão do Learner Lab precisar ser
remarcada.

## 8. Revisão pós-implementação

O desenho de arquitetura foi revisado após a implementação
(`img/arquitetura.png`). As camadas e o fluxo planejados se mantiveram. O que
mudou, e por quê:

| Planejado | Implementado | Motivo |
|---|---|---|
| Segunda tabela gold "provavelmente o funil por tipo de evento e mês" | `funil_mensal`: views, carrinhos, compras, usuários ativos, taxas de passagem entre etapas e receita por ano/mês | Confirmado. O funil responde a pergunta de comportamento ao longo do tempo, e o desenho agora mostra o nome das duas tabelas |
| `stream` consumindo lotes de tamanho fixo | Tamanho do lote proporcional ao volume (mínimo de 20 eventos, máximo de ~20 micro-lotes) | Com 20 eventos fixos, os 5 M eventos virariam 250 mil micro-lotes, cada um com custo fixo de agendamento |
| Validação da silver lendo JSON com `from_json` | Detecção de JSON malformado com `get_json_object` | Um teste com registros inválidos mostrou que, no Spark 3.5, `from_json` devolve uma struct com campos nulos, e não nulo |
| Ambiente `python:3.10-slim` | `python:3.10-slim-bookworm`, com `SPARK_LOCAL_HOSTNAME` e `HOME` definidos no `run.sh` | O Debian 13 (base atual da tag `slim`) não traz o OpenJDK 17, e no container sem rede o nome do host não é resolvível |
| Bucket por "caminho alternativo permitido" | `aws_cloudformation_stack` + `terraform_data` que esvazia o bucket no destroy | O CloudFormation é liberado no Learner Lab e mantém o bucket no estado do Terraform |
| Comparação de organização física "a definir" | JSON Lines sem partição × Parquet particionado por `ano/mes`, no Athena | As duas organizações já existiam no pipeline (raw e silver), e o Athena aparece no desenho com essa função |
| Número de workers definido por argumento | 4 × G.1X, escolhido após medir 2 e 4 workers | Com 4 workers o job foi 2,17× mais rápido e 8% mais barato (`aws-lab/nuvem.md`) |
| Cronograma de 09/12 a 20/12 | Implementação, execução na AWS e primeira versão da documentação concentradas em 09/12 | A sessão do Learner Lab estava ativa, e a parte de nuvem foi antecipada para aproveitá-la. Revisão do texto e entrega seguem para os dias seguintes |

**Objetivos (seção 2):**
- **atingidos:** O1–O5 (11 estágios, 45 testes passando no container sem
  rede, API pronta em menos de 1 s), O6–O8 (Terraform validado e aplicado,
  job em `SUCCEEDED` sobre 5 M eventos, gold igual ao estágio `sql`) e O9
  (custo para 1 TB por base e comparação no Athena);
- o `terraform destroy` encerrou a infraestrutura ao fim da sessão (evidência 06), e o esvaziamento automático do bucket funcionou como planejado.
