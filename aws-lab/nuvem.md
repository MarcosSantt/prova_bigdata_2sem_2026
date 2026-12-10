# Nuvem: processamento em escala no AWS Academy Learner Lab

Infraestrutura em `aws-lab/infra/` (Terraform), job PySpark em `aws-lab/job/`,
scripts em `aws-lab/scripts/` e evidências em `aws-lab/evidencias/`. Tudo foi
executado no **Learner Lab**, em `us-east-1`, com a sessão `voclabs` e a
`LabRole`, em 09/12/2026, entre 21:55 e 22:33 (horário de Brasília).

## Resumo da execução real

| Etapa | Resultado | Evidência |
|---|---|---|
| Identidade | `assumed-role/voclabs/...`, conta mascarada | `01_sts_get_caller_identity.txt` |
| `terraform apply` | 7 recursos criados (bucket via CloudFormation em 28 s) | `02_terraform_apply.txt` |
| Upload raw | 7 objetos, 984.256.527 bytes (938,7 MiB). A primeira listagem (03) foi feita antes do envio do `features.parquet`, gerado à parte por falta de memória, e mostra 6 objetos e 892,8 MiB | `03_s3_raw_escala.txt`, `03b_s3_raw_escala_completo.txt` |
| Teste com volume pequeno | 20.000 eventos, `SUCCEEDED` em 96 s | (execução registrada no histórico do job) |
| Glue Job em escala | `SUCCEEDED`, 231 s, 4 × G.1X, 924 DPU-segundos | `04_glue_job_succeeded.txt` |
| Métricas do job | 5.000.000 eventos, 250.000 produtos, 1.250.000 reviews válidos, 0 rejeitados; gold com 5 e 115 linhas | `04b_glue_job_log_metricas.txt` |
| Crawler | `SUCCEEDED` em 39,3 s, 2 tabelas criadas | `05a_glue_crawler_gold.txt` |
| Athena na gold | receita por categoria e funil anual | `05_…txt`, `05b_…txt` |
| Comparação de organização física | JSON × Parquet particionado | `07_athena_comparacao_organizacao.txt` |
| Job com 2 workers (dimensionamento) | `SUCCEEDED`, 502 s, 1.004 DPU-segundos | `08_glue_job_2_workers.txt` |
| `terraform destroy` | 7 recursos destruídos às 22:33 (bucket esvaziado em 10 s pelo `terraform_data`, stack removida em 12 s); bucket, job e stack confirmados como inexistentes | `06_terraform_destroy.txt` |

As evidências são os registros de terminal gravados pelo `scripts/evidencia.sh`,
que anota data e hora local e UTC, a região, o comando e o código de saída, e
mascara número da conta, chaves e tokens antes de gravar o arquivo.

## 1. Reprodução

Pré-requisitos: Docker, Terraform ≥ 1.5, AWS CLI v2 e as credenciais do Learner Lab
(*AWS Details → Show*) num arquivo **fora do repositório**.

```bash
# 0) Credenciais da sessão do Learner Lab (expiram a cada sessão; nunca versionar)
export AWS_SHARED_CREDENTIALS_FILE=$HOME/.aws/learner-lab-credentials   # cole o bloco [default] aqui
export AWS_DEFAULT_REGION=us-east-1
aws sts get-caller-identity                     # deve mostrar assumed-role/voclabs

# 1) Ambiente e dados (na raiz do repositório)
docker build -t mercadofacil .
docker run --rm -v "$PWD:/app" -w /app -u "$(id -u):$(id -g)" -e HOME=/tmp mercadofacil \
  python gerar_dados.py --modo escala --seed 42 --volume 20000 --saida aws-lab/data/pequeno
docker run --rm -v "$PWD:/app" -w /app -u "$(id -u):$(id -g)" -e HOME=/tmp mercadofacil \
  python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala
# Em máquinas com pouca RAM (< 8 GB) o features.parquet pode ser gerado à parte:
#   ... gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala --formatos features.parquet

# 2) Validação local do job (sem AWS)
docker run --rm --network none -v "$PWD:/app" -w /app mercadofacil \
  python aws-lab/job/etl_mercadofacil.py --entrada aws-lab/data/pequeno --saida /tmp/lake

# 3) Infraestrutura
cd aws-lab/infra
cp terraform.tfvars.example terraform.tfvars    # preencha o ARN da LabRole e um nome de bucket único
terraform init
terraform fmt -check && terraform validate
terraform plan -out=plano.tfplan
terraform apply plano.tfplan
BUCKET=$(terraform output -raw nome_bucket)
cd ../..

# 4) Ingestão na raw (sem alteração dos arquivos)
aws s3 cp aws-lab/data/escala/ "s3://$BUCKET/raw/" --recursive
aws s3 ls "s3://$BUCKET/raw/" --recursive --human-readable --summarize

# 5) Teste com volume pequeno e depois o volume completo
aws s3 cp aws-lab/data/pequeno/ "s3://$BUCKET/teste-pequeno/raw/" --recursive --exclude "*.parquet"
aws-lab/scripts/executar_job.sh mercadofacil-etl \
  "{\"--entrada\":\"s3://$BUCKET/teste-pequeno/raw\",\"--saida\":\"s3://$BUCKET/teste-pequeno\"}"
aws-lab/scripts/executar_job.sh mercadofacil-etl          # argumentos padrão: raw/ → silver/, gold/, quarentena/

# 6) Catálogo e consultas
aws-lab/scripts/executar_crawler.sh
aws-lab/scripts/athena.sh "SELECT * FROM receita_por_categoria ORDER BY revenue DESC"
BUCKET=$BUCKET aws-lab/scripts/comparacao_organizacao.sh

# 7) Encerramento (ao fim de CADA sessão de trabalho)
cd aws-lab/infra && terraform destroy
```

Para gerar as evidências com data/hora e mascaramento, cada comando pode ser
prefixado por `aws-lab/scripts/evidencia.sh aws-lab/evidencias/<arquivo>.txt`.

### O que precisei contornar por causa do Learner Lab

| Restrição | Contorno |
|---|---|
| `aws_s3_bucket` bloqueado por SCP (aviso do enunciado; não tentei criá-lo para não arriscar estado inconsistente) | Bucket declarado num template do **CloudFormation** (`aws_cloudformation_stack`), com acesso público bloqueado, criptografia AES256 e `BucketOwnerEnforced`. O apply real criou a stack em 28 s |
| CloudFormation não apaga bucket com objetos | `terraform_data` dependente da stack, com provisionador de destroy `aws s3 rm --recursive`, destruído **antes** da stack |
| Não é permitido criar roles ou policies IAM | Glue Job e crawler usam a **LabRole** por ARN (`var.lab_role_arn`), validada por regex |
| Credenciais temporárias que expiram | `AWS_SHARED_CREDENTIALS_FILE` apontando para um arquivo fora do repositório; nada de credencial em `.tf` ou `tfvars` |
| `pricing:GetProducts` negado à sessão `voclabs` (testado: `AccessDeniedException`) | Preços obtidos do arquivo público **AWS Price List** (sem autenticação) |
| Região única | Variável `regiao` com `validation` que só aceita `us-east-1` |

## 2. Custo e dimensionamento

### 2.1 Tipo e número de workers (medido)

Rodei o mesmo job, sobre os mesmos 5 M de eventos, com duas configurações:

| Configuração | Executores efetivos | Tempo de execução | DPU-segundos | Custo (US$ 0,44/DPU-h) | Evidência |
|---|---|---|---|---|---|
| 2 × G.1X | 1 driver + 1 executor (4 vCPU) | 502 s | 1.004 | US$ 0,1227 | 08 |
| **4 × G.1X (escolhida)** | 1 driver + 3 executores (12 vCPU) | **231 s** | **924** | **US$ 0,1129** | 04 |

**Escolha: 4 workers G.1X.** Com 4 workers o job foi **2,17× mais rápido e 8%
mais barato** que com 2. Isso acontece porque, no Glue, um dos workers é o driver:
com 2 workers sobra um único executor, que processa todas as tarefas em série
de 4 em 4, enquanto o driver fica ocioso a maior parte do tempo. Com 4 workers
o número de executores triplica (1 → 3), e o tempo cai mais que pela metade, o
que compensa pagar o dobro de DPUs por segundo.

**Por que G.1X e não G.2X:** o maior arquivo de entrada tem 623,7 MiB, e a
silver de eventos fica com 136,5 MiB em Parquet. Nenhuma etapa precisa de
muita memória por executor: os produtos (250 mil) vão em *broadcast* e as
agregações da gold têm no máximo 115 grupos. O G.2X dobra memória e preço por
worker sem gargalo de memória para resolver.

**Por que não mais de 4:** o `events.jsonl` é lido em partições de 128 MB, ou
seja, em **5 tarefas** na leitura (623,7 MiB ÷ 128 MiB). Os 12 vCPUs dos 3
executores já cobrem essa fase. Mais workers ajudariam só nos *shuffles*
(deduplicação e agregações), ao custo de mais tempo ocioso na leitura e da
cobrança mínima de 1 minuto por execução. Não medi configurações acima de 4,
então essa conclusão vale para o volume testado. Para o cenário de 1 TB abaixo,
o número de workers precisa crescer junto com o volume.

### 2.2 Estimativa de custo de ponta a ponta: 1 TB por base

**Cenário:** eventos, produtos, reviews e features com **1 TB cada** (4 TB na
raw), no mesmo formato do gerador, processados pelo pipeline montado aqui
(S3 → Glue Job → S3 → Crawler → Data Catalog → Athena).

**Preços unitários** (on-demand, `us-east-1`), extraídos do arquivo oficial
**AWS Price List** e consultados em **09/12/2026**:

| Item | Preço | Fonte (publicação) |
|---|---|---|
| S3 Standard, primeiros 50 TB/mês | US$ 0,023 por GB-mês | `pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json` (09/12/2026) |
| S3 PUT/COPY/POST/LIST | US$ 0,005 por 1.000 requisições | idem |
| S3 GET e demais | US$ 0,0004 por 1.000 requisições | idem |
| Glue ETL (Glue 4.0) | US$ 0,44 por DPU-hora, cobrança por segundo, mínimo de 1 min | `…/AWSGlue/current/us-east-1/index.json` (01/12/2026) e aws.amazon.com/glue/pricing |
| Glue Crawler | US$ 0,44 por DPU-hora | idem |
| Glue Data Catalog | 1 milhão de objetos e 1 milhão de requisições grátis/mês; depois US$ 1 por 100 mil objetos e US$ 1 por milhão de requisições | idem |
| Athena | US$ 5,00 por TB escaneado, mínimo de 10 MB por consulta; DDL e consultas com falha não são cobrados | `…/AmazonAthena/current/us-east-1/index.json` (01/12/2026) e aws.amazon.com/athena/pricing |

**Premissas:**

1. **Frequência:** reprocessamento completo **1 vez por mês**. A conta é por mês.
2. **Tempo de processamento extrapolado da medição:** o job leu 800,7 MiB de
   entrada (eventos, produtos e reviews em JSON) com 924 DPU-segundos, ou seja,
   **0,8666 MiB por DPU-segundo**. Para 3 TB de entrada (o `features` não é lido
   pelo job): 3 × 1.048.576 MiB ÷ 0,8666 = **3.630.000 DPU-segundos ≈ 1.008,3
   DPU-horas**. Com 50 workers, isso dá cerca de 20 h de execução. A
   extrapolação linear é uma aproximação: o custo fixo de partida pesa menos em
   escala (favorece), mas a deduplicação por `event_id` é um shuffle que pode
   crescer mais que linearmente (desfavorece).
3. **Retenção:** raw e silver ficam o mês inteiro em S3 Standard. A silver ocupa
   o tamanho medido em Parquet em relação ao JSON de origem: eventos 21,89%,
   produtos 7,65%, reviews 9,15%, ou seja, **396,1 GB** para 3 TB de entrada. Gold
   e quarentena são desprezíveis (a gold tem 8,5 KB: as agregações não crescem com o volume).
4. **Volume escaneado por consulta** (proporções medidas no Athena, seção 3):
   - 600 consultas/mês sobre a gold → cobradas pelo mínimo de 10 MB cada;
   - 300 consultas/mês filtrando um mês na silver particionada → 0,0337% do
     tamanho do JSON = **0,34 GB** cada;
   - 30 consultas/mês de varredura completa na silver em Parquet → 3,87% do JSON = **39,6 GB** cada.
5. **Requisições S3:** upload multipart com partes de 8 MiB (padrão da AWS CLI):
   4 TB ÷ 8 MiB = 524.288 PUTs; leitura do job em blocos de 8 MiB: 393.216 GETs.
6. **Crawler:** 1 execução por mês sobre a gold. Medi 39,3 s; considerei 2 DPUs
   por 10 minutos, por segurança, já que a página não informa a duração mínima cobrada.

**Conta (por mês):**

| Componente | Conta | Custo (US$) |
|---|---|---|
| S3 raw | 4.096 GB × 0,023 | 94,21 |
| S3 silver | 396,1 GB × 0,023 | 9,11 |
| S3 PUT (upload) | 524.288 ÷ 1.000 × 0,005 | 2,62 |
| S3 GET (leitura do job) | 393.216 ÷ 1.000 × 0,0004 | 0,16 |
| **Glue Job** | 1.008,3 DPU-h × 0,44 | **443,66** |
| Glue Crawler | 2 DPU × (10/60) h × 0,44 | 0,15 |
| Glue Data Catalog | 4 tabelas + ~115 partições, poucas requisições (dentro do gratuito) | 0,00 |
| Athena na gold | 600 × 10 MB = 0,0057 TB × 5 | 0,03 |
| Athena, filtro por mês na silver | 300 × 0,34 GB = 0,101 TB × 5 | 0,51 |
| Athena, varredura completa na silver | 30 × 39,6 GB = 1,161 TB × 5 | 5,81 |
| **Total estimado** | | **≈ 556,24 / mês** |

**O que domina o custo:**

1. **Glue Job: 79,8%** (US$ 443,66). O reprocessamento completo de 3 TB
   todo mês é o maior gasto.
2. **Armazenamento da raw: 16,9%** (US$ 94,21). São 4 TB de JSON guardados em S3 Standard.
3. **Athena: ~1%.** O custo das consultas só é baixo **por causa** do Parquet e
   do particionamento. Se as mesmas 330 consultas da silver lessem o JSON
   original (1 TB por consulta), o Athena custaria 330 × US$ 5 = **US$ 1.650/mês**,
   quase 3 vezes o pipeline inteiro.

**O que eu mudaria para reduzir o custo:**

| Mudança | Efeito estimado |
|---|---|
| **Processamento incremental**: processar só as partições novas (por dia) em vez de reprocessar 3 TB, com *job bookmarks* do Glue | O Glue passa a custar proporcionalmente ao volume novo; para 1/30 do volume por dia, o custo mensal fica próximo do atual, mas sem pico, e a gold fica atualizada diariamente |
| Migrar o job para **Glue 6.0+** (US$ 0,308/DPU-h no Price List) | −30% no Glue: 1.008,3 × 0,308 = US$ 310,56 (o enunciado exige Glue 4.0, por isso não foi feito) |
| Ler `events.parquet` em vez de `events.jsonl` quando a origem já entregar Parquet (7,4× menor) | Menos leitura de S3 e menos parsing de JSON por DPU |
| Classe de armazenamento mais barata ou compressão para a raw depois de processada (regra de ciclo de vida) | Reduz os 16,9% da raw; mantenho só a raw recente em S3 Standard |
| Manter as consultas de negócio na **gold** e proibir varredura de JSON (workgroup com limite de bytes escaneados por consulta) | Evita o cenário de US$ 1.650/mês do Athena |

## 3. Organização física dos dados

**Tabela comparada:** eventos (5.000.000 linhas), em duas organizações:

- **A — JSON Lines sem partição:** cópia de `raw/events.jsonl` em
  `comparacao/eventos_json/`, tabela `eventos_json` (SerDe JSON);
- **B — Parquet particionado por `ano/mes`:** a silver gravada pelo job,
  tabela `eventos_parquet` (115 partições, `MSCK REPAIR TABLE`).

As duas tabelas devolveram **exatamente os mesmos resultados**, o que confirma
que só a organização física muda.

| Consulta | Organização | Dados escaneados | Tempo do motor | Resultado |
|---|---|---|---|---|
| Receita das compras de **junho/2025** | A (JSON) | **623,67 MB** | 1.534 ms | 4.330 compras, R$ 1.103.477,84 |
| | B (Parquet particionado) | **0,21 MB** | 1.192 ms | idêntico |
| Contagem e soma por `event_type`, **base inteira** | A (JSON) | **623,67 MB** | 1.575 ms | 3.002.011 / 1.497.651 / 500.338 |
| | B (Parquet particionado) | **24,14 MB** | 1.581 ms | idêntico |

**Por que a diferença ocorre:**

1. **Poda de partições (*partition pruning*).** Na consulta de junho/2025, o
   filtro `ano = 2025 AND mes = 6` é resolvido pelo catálogo **antes** de ler
   qualquer dado: o Athena abre só a pasta `ano=2025/mes=6/` (1 de 115). No JSON
   o filtro é sobre `ts`, que só é conhecido depois de ler e interpretar cada
   linha, então os 623,67 MB inteiros são escaneados para aproveitar ~0,9% deles.
   Resultado: **2.970 vezes menos dados** (623,67 ÷ 0,21).
2. **Armazenamento colunar.** Na consulta da base inteira não há poda, mas o
   Parquet guarda cada coluna separadamente, e a consulta lê só `event_type` e
   `price` (2 de 7 colunas). O JSON é orientado a linha: para ler 2 campos é
   preciso ler o texto inteiro de cada linha, incluindo os nomes das chaves
   repetidos 5 milhões de vezes. Resultado: **25,8 vezes menos dados**
   (623,67 ÷ 24,14).
3. **Codificação e compressão.** O Parquet usa *dictionary encoding* (só 3
   valores distintos em `event_type`) e compressão Snappy por coluna, e números
   ficam em binário em vez de texto.

**Sobre o tempo:** os tempos ficaram parecidos (1,2 a 1,6 s) porque, com 624 MB,
o Athena paraleliza a leitura em muitos nós e o tempo é dominado pelo custo
fixo de planejar e agendar a consulta. A diferença que importa nesta escala é
o **volume escaneado**, porque é por ele que o Athena cobra: US$ 5/TB. Com 1 TB
por consulta, a diferença viraria tempo também, já que o JSON não teria como
evitar a leitura completa.

## 4. IAM de menor privilégio (proposta para produção)

No Learner Lab tudo roda com a `LabRole`, que tem permissões amplas e não pode
ser alterada. Em produção eu separaria **duas roles**, cada uma com só o que
precisa. Nada disto foi criado no Lab.

### Role do Glue Job (`mercadofacil-glue-etl`)

Confiança: `glue.amazonaws.com`. Permissões:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListarSoPrefixosDoPipeline",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::mercadofacil-lake-XXXX",
      "Condition": { "StringLike": { "s3:prefix": ["raw/*", "silver/*", "gold/*", "quarentena/*", "scripts/*", "tmp/glue/*"] } }
    },
    {
      "Sid": "LerRawEScript",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": ["arn:aws:s3:::mercadofacil-lake-XXXX/raw/*", "arn:aws:s3:::mercadofacil-lake-XXXX/scripts/*"]
    },
    {
      "Sid": "EscreverCamadasProcessadas",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::mercadofacil-lake-XXXX/silver/*",
        "arn:aws:s3:::mercadofacil-lake-XXXX/gold/*",
        "arn:aws:s3:::mercadofacil-lake-XXXX/quarentena/*",
        "arn:aws:s3:::mercadofacil-lake-XXXX/tmp/glue/*"
      ]
    },
    {
      "Sid": "LogsDoJob",
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/*"
    },
    {
      "Sid": "MetricasDoJob",
      "Effect": "Allow",
      "Action": "cloudwatch:PutMetricData",
      "Resource": "*",
      "Condition": { "StringEquals": { "cloudwatch:namespace": "Glue" } }
    }
  ]
}
```

Decisões de privilégio mínimo:

- **raw é só leitura.** O job nunca altera nem apaga o dado original, nem por
  engano: não há `PutObject`/`DeleteObject` em `raw/*`.
- `DeleteObject` existe **só** nas camadas que o job sobrescreve (`mode("overwrite")`
  apaga os arquivos anteriores). `GetObject` em `silver/*` é necessário porque a
  gold é calculada a partir da silver.
- `ListBucket` é restrito por prefixo, e não há `s3:*` nem acesso a outros buckets.
- Logs só nos grupos `/aws-glue/*`, e métricas só no namespace `Glue`, sem
  permissão para ler logs ou métricas de outros serviços.
- Não há ações do Glue Data Catalog nesta role, porque o job não cria tabelas
  (quem cataloga é o crawler).

### Role do crawler (`mercadofacil-glue-crawler`)

- `s3:GetObject` em `gold/*` e `s3:ListBucket` com `s3:prefix = gold/*`, ou seja,
  **sem acesso** a raw, silver e quarentena, que têm `user_id` e linhas brutas;
- `glue:GetDatabase`, `glue:GetTable(s)`, `glue:CreateTable`, `glue:UpdateTable`,
  `glue:BatchCreatePartition`, `glue:BatchGetPartition` e `glue:GetPartitions`,
  restritos a `arn:aws:glue:us-east-1:<conta>:catalog`, `…:database/mercadofacil_lake`
  e `…:table/mercadofacil_lake/*`;
- logs em `/aws-glue/crawlers*`.

### Analistas (Athena)

Para quem consulta, um grupo com `athena:StartQueryExecution`/`GetQueryResults`
restrito ao workgroup `mercadofacil-analise`, leitura do catálogo e de `gold/*`,
e escrita só em `athena-resultados/`. A quarentena, que guarda linhas brutas,
fica acessível só à equipe de engenharia de dados.
