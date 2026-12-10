# Fundamentos de Big Data na MercadoFacil

Este documento justifica por que o problema da MercadoFacil é um problema de
Big Data, qual estratégia de escalabilidade foi adotada e quais cuidados éticos
e de privacidade o domínio exige. Todos os números foram medidos nos dados do
gerador (seed 42): a amostra em `data/amostra/` e o dataset em escala (5 milhões
de eventos) enviado ao S3 e processado pelo Glue. As fontes de cada número
estão indicadas entre parênteses.

## 1. Características de Big Data

Usei o modelo dos **5 Vs**, mas não dou o mesmo peso a todos: os dados mostram que
**volume** e **variedade** são as características dominantes neste projeto,
enquanto a **velocidade** do dataset gerado é baixa e precisa ser discutida com
honestidade. Para cada V, escolhi a métrica que mais influencia uma decisão de arquitetura.

### 1.1 Volume — a métrica é "bytes por evento × eventos"

| Medida | Valor | Fonte |
|---|---|---|
| Eventos no dataset em escala | 5.000.000 | `wc -l events.jsonl` |
| Tamanho de `events.jsonl` | 653.947.457 bytes (623,7 MiB) | `ls -l`, `aws s3 ls` (evidência 03) |
| Bytes por evento em JSON | 130,8 bytes | 653.947.457 ÷ 5.000.000 |
| Camada raw completa (7 arquivos) | 984.256.527 bytes (938,7 MiB) | `aws s3 ls --summarize` |
| Produtos / reviews | 250.000 / 1.250.000 | gerador; log do job Glue |
| Mesmos eventos em Parquet (`events.parquet`) | 84,8 MiB (7,4× menor) | evidência 03 |

Escolhi **bytes por evento** como métrica principal porque ela permite projetar
o volume para o crescimento do negócio: 1 TB de eventos em JSON equivale a
cerca de **7,6 bilhões de eventos** (10¹² ÷ 130,8), que é o cenário usado na
estimativa de custo do `aws-lab/nuvem.md`. Nessa escala, um único arquivo não
cabe na memória de uma máquina comum (a máquina deste projeto tem 6 GB de RAM).
Isso aconteceu de verdade: o próprio gerador foi encerrado por falta de memória
ao materializar todos os formatos de uma vez. O processamento precisa ser
distribuído e o armazenamento, separado da computação.

A segunda métrica é a **razão JSON/Parquet** (7,4×). Ela mostra que o formato de
armazenamento é uma decisão de volume tão importante quanto o número de linhas,
e por isso a silver é gravada em Parquet.

### 1.2 Variedade — a métrica é "quantos formatos e quantos tipos de estrutura"

| Conjunto | Formato | Estrutura |
|---|---|---|
| events | JSON Lines e Parquet | estruturado (6 campos tipados) |
| products | array JSON e Parquet | semiestruturado (documento por produto) |
| reviews | JSON Lines com texto livre | semiestruturado + não estruturado (`text`) |
| titles | texto puro, uma linha por título | não estruturado |
| features | Parquet | estruturado, derivado para ML |

São **4 formatos físicos** (JSON Lines, array JSON, Parquet e texto) e **3 graus de
estrutura** convivendo no mesmo pipeline. Isso justificou ferramentas diferentes por
tipo de dado: modelo de documentos para o catálogo, léxico para o texto das
reviews, Spark SQL para os dados tabulares, MapReduce para o texto puro.

### 1.3 Velocidade — a métrica é "eventos por segundo" (gerados e processados)

O gerador cria **um evento a cada 60 segundos** (`ts` avança 60 s por evento).
Os 5 milhões de eventos cobrem de 01/01/2024 a 04/07/2033, ou seja, **1.440
eventos por dia**. Para um marketplace isso é pouco, e aqui a velocidade
**não** é uma característica forte do dataset.

A velocidade aparece do lado do processamento: o Glue Job processou os 5
milhões de eventos, mais 250 mil produtos e 1,25 milhão de reviews, em **231
segundos** com 4 workers G.1X (evidência 04). Isso dá cerca de 21.600 eventos/s
(5.000.000 ÷ 231), sem contar produtos e reviews. O estágio `stream`
demonstra o modelo de consumo em fluxo (micro-lotes com estado acumulado), que
seria necessário se os eventos chegassem em tempo real a partir das aplicações.

### 1.4 Veracidade — a métrica é "percentual de registros rejeitados"

| Conjunto | Válidos | Rejeitados | Fonte |
|---|---|---|---|
| events | 5.000.000 | 0 | log do job (evidência 04b) |
| products | 250.000 | 0 | idem |
| reviews | 1.250.000 | 0 | idem |

O dataset gerado é limpo (0% de rejeição em 6,5 milhões de registros), mas a
plataforma **não pode partir dessa premissa**: dados reais chegam com JSON
truncado, preços negativos, tipos de evento novos e duplicatas por reenvio. Por
isso a silver tem 9 regras para eventos, com quarentena e motivo
(`aws-lab/REGRAS_SILVER.md`), e cada regra foi testada com registros inválidos de
propósito. Outro indicador de veracidade é a coerência entre o sentimento
calculado e a nota (`rating`): concordância de 100% na amostra (ver `analise.md`).

### 1.5 Valor — a métrica é "receita e conversão que os dados explicam"

| Indicador (dataset em escala) | Valor | Fonte |
|---|---|---|
| Compras | 500.338 (10,0% dos eventos) | Athena, evidência 07 |
| Receita total das compras | R$ 127.579.287,65 | soma da gold `receita_por_categoria` |
| Conversão visualização → compra | 16,67% (500.338 ÷ 3.002.011) | Athena |
| Maior categoria | casa, R$ 25.766.547,13 (20,2%) | evidência 05 |

O valor está em transformar 938,7 MiB de arquivos brutos em tabelas de poucos KB
(a gold de receita tem 1.360 bytes) que respondem diretamente às perguntas do negócio.

## 2. Estratégia de escalabilidade

**Escolha: escalabilidade horizontal (*scale-out*) com armazenamento e
processamento separados.** Os dados ficam no S3 (camadas raw, silver e gold) e o
processamento roda em workers Spark que podem ser adicionados conforme o volume
(Glue). Sobre essa base, três técnicas reduzem o trabalho por consulta:

1. **Formato colunar (Parquet) na silver:** os eventos caíram de 623,7 MiB em JSON
   para 136,5 MiB em Parquet (143.128.141 bytes, incluindo a coluna `event_time`
   adicionada), e uma consulta que lê duas colunas escaneou só 24,14 MB.
2. **Particionamento por `ano/mes`:** a mesma consulta restrita a um mês escaneou
   0,21 MB em vez de 623,67 MB (comparação completa em `aws-lab/nuvem.md`).
3. **Pré-agregação antes do shuffle** (`reduceByKey`, agregação parcial do Spark):
   com só 50 usuários e 5 categorias, as somas são combinadas dentro de cada
   partição, e o volume que cruza a rede não cresce com o número de eventos.

**Por que horizontal e não vertical:** escalar verticalmente (uma máquina maior)
tem teto físico e custo crescente, e mantém um ponto único de falha. O cenário de
1 TB por base (4 TB no total, cerca de 7,6 bilhões de eventos) não cabe na memória
de nenhuma instância comum. Com o modelo horizontal, o mesmo código roda nos 60
eventos da amostra (Spark `local[2]`), nos 20 mil do teste e nos 5 milhões no
Glue, mudando só o número de workers.

**Trade-offs:**

- **Custo fixo de distribuição.** Para dados pequenos o Spark é mais lento que
  Python puro: o estágio `dw`, que ordena no máximo 5 linhas, não usa Spark
  justamente por isso. No Glue, o tempo de partida e a cobrança mínima de 1
  minuto por execução pesam em jobs curtos.
- **Escalar não é linear.** Mais workers reduzem o tempo só enquanto há
  partições suficientes para todos. Medi duas configurações do mesmo job para
  escolher o número de workers (`aws-lab/nuvem.md`).
- **Consistência e duplicação.** Separar armazenamento e processamento implica
  guardar o mesmo dado em mais de um formato (raw + silver) e aceitar que a gold
  é recalculada em lote, e não atualizada a cada evento.
- **Partição bem escolhida ajuda, mal escolhida atrapalha.** `ano/mes` gera 115
  partições de ~1,2 MB. Particionar por dia geraria ~3.500 arquivos minúsculos e
  pioraria a leitura (problema dos *small files*).

## 3. Riscos éticos e de privacidade

### 3.1 Dados que exigem cuidado

| Dado | Por que exige cuidado |
|---|---|
| `user_id` nos eventos | É um identificador pseudônimo, mas continua sendo **dado pessoal**: liga todos os eventos de uma pessoa e pode ser reidentificado com o cadastro da plataforma |
| Sequência de eventos por usuário (navegação, carrinho, compra, `ts`) | Permite montar **perfil comportamental**: horários, interesses, poder de compra. Com só 50 usuários na base, cada perfil fica ainda mais individualizado |
| `text` das reviews | Texto livre pode conter nome, telefone, endereço ou informação de saúde (por exemplo, a review de um produto médico) |
| Quarentena (`registro_original`) | Guarda a linha bruta, inclusive dados que não passaram na validação, e escapa dos controles aplicados à silver se não for protegida |
| Modelo de conversão (`ml`) | Uma decisão automatizada (preço, oferta, crédito) baseada em perfil pode discriminar grupos de usuários |

### 3.2 Normas aplicáveis

- **LGPD (Lei nº 13.709/2018):**
  - **art. 5º, I e III**: dado pessoal inclui identificadores como o `user_id`, e dado anonimizado é só aquele que não pode ser revertido. Pseudonimização (art. 13, §4º) não tira o dado do alcance da lei;
  - **art. 6º**: princípios de finalidade, necessidade (minimização) e segurança;
  - **art. 7º**: base legal para o tratamento (execução de contrato para a compra; legítimo interesse ou consentimento para análise de comportamento);
  - **art. 18**: direitos do titular (acesso, correção, eliminação);
  - **art. 20**: direito de revisão de decisões tomadas unicamente por tratamento automatizado, o que atinge o uso do modelo de conversão para definir ofertas;
  - **art. 37 e 38**: registro das operações e relatório de impacto à proteção de dados (RIPD) para tratamentos de risco, como o *profiling*;
  - **art. 46**: medidas de segurança técnicas e administrativas.
- **Marco Civil da Internet (Lei nº 12.965/2014), art. 15:** obriga provedores de
  aplicação a guardar registros de acesso por 6 meses. Isso influencia a
  retenção dos eventos de navegação, que não podem ser apagados antes, mas
  também não devem ser guardados identificados indefinidamente.

### 3.3 Medidas adotadas ou propostas

| Medida | Situação no projeto |
|---|---|
| Bucket privado, sem acesso público, com criptografia em repouso (SSE-S3, AES256) | **Implementado** no template do CloudFormation |
| Separação raw / silver / gold, com o Athena expondo só a gold agregada (sem `user_id`) | **Implementado**: as tabelas `receita_por_categoria` e `funil_mensal` não têm identificador de usuário |
| Credenciais fora do repositório (`.gitignore` para `tfvars`, estado e `.aws/`) e evidências com conta e chaves mascaradas | **Implementado** (`aws-lab/scripts/evidencia.sh`) |
| IAM de menor privilégio por camada (leitura em raw, escrita em silver/gold) | **Descrito** em `aws-lab/nuvem.md` (o Learner Lab não permite criar roles) |
| Pseudonimização forte: substituir `user_id` por HMAC-SHA256 com chave guardada fora do lake (Secrets Manager) já na silver | Proposta: com 50 usuários, um hash sem chave seria revertido por força bruta em milissegundos |
| Retenção: eventos identificados por 6 meses (Marco Civil), depois agregados ou anonimizados; quarentena apagada após 30 dias por regra de ciclo de vida do S3 | Proposta |
| Mascarar padrões de e-mail, telefone e CPF no `text` das reviews antes da silver | Proposta |
| RIPD antes de usar o modelo de conversão em decisões, com revisão humana disponível (art. 20) e verificação de viés por grupo de usuários | Proposta |

## 4. HDFS: blocos e espaço bruto do `events.jsonl` em escala

Parâmetros: arquivo de **653.947.457 bytes** (medido), bloco de **128 MB**
(128 × 1024² = 134.217.728 bytes) e fator de replicação **3**.

**Número de blocos:**

```
653.947.457 ÷ 134.217.728 = 4,872…  →  ⌈4,872⌉ = 5 blocos
4 blocos cheios de 128 MiB      = 536.870.912 bytes
1 bloco final                    = 653.947.457 − 536.870.912 = 117.076.545 bytes (≈ 111,65 MiB)
```

**Espaço bruto ocupado no cluster:**

```
653.947.457 bytes × 3 réplicas = 1.961.842.371 bytes ≈ 1.870,96 MiB ≈ 1,83 GiB
5 blocos × 3 réplicas = 15 réplicas de bloco distribuídas entre os DataNodes
```

O último bloco **não** ocupa 128 MiB inteiros: o HDFS grava só os bytes reais.
O espaço bruto é, portanto, exatamente 3 × o tamanho do arquivo, e não
15 × 128 MiB (1.920 MiB).

**O que cada parâmetro garante:**

- **Tamanho de bloco (128 MB):** define a unidade de distribuição e de
  paralelismo. Cada bloco pode ser lido por uma tarefa *map* diferente, então
  este arquivo permite até 5 tarefas em paralelo. Blocos grandes reduzem a
  quantidade de metadados que o NameNode mantém em memória (5 entradas em vez
  de milhares) e tornam a leitura sequencial, amortizando o tempo de busca do
  disco. Blocos grandes demais reduziriam o paralelismo: com 1 GB por bloco,
  este arquivo teria um único *map*.
- **Fator de replicação (3):** garante **tolerância a falhas** e
  **disponibilidade**. Cada bloco existe em 3 DataNodes (pela política padrão,
  um no rack local e dois em outro rack), então o arquivo sobrevive à perda de
  até 2 nós, ou de um rack inteiro, sem perda de dados. Também melhora a
  **localidade**: o escalonador tem 3 opções de nó para rodar a tarefa onde o
  dado já está. O custo é o triplo de espaço (1,83 GiB para 0,61 GiB de dados) e
  o triplo de escrita na ingestão.

Para comparação, no S3 (usado na parte de nuvem) a durabilidade é garantida pela
AWS, que replica em várias zonas de disponibilidade, e a cobrança é sobre os
623,7 MiB lógicos, sem a multiplicação por 3 visível ao usuário.
