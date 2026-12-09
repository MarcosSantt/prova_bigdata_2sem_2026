# Decisões técnicas

> Template. Apague as instruções em itálico e preencha tudo com as **suas**
> escolhas. Cada estágio e cada parte da nuvem precisa de uma entrada.
> Argumentos genéricos ("é a mais usada", "é mais fácil") não pontuam.
> Use fatos dos dados da MercadoFacil: tamanho, formato, cardinalidade,
> distribuição, custo, tempo medido.

## Como preencher uma entrada

| Campo | O que escrever |
|---|---|
| **Problema** | O que o estágio precisa resolver, em uma frase, com o contexto dos dados. |
| **Escolha** | O que você usou (ferramenta, API, técnica ou modelo) e como ficou o desenho. |
| **Alternativas consideradas** | Ao menos uma outra opção real, e o que ela faria diferente. |
| **Por que a escolha** | Argumentos ligados ao problema e aos dados, com números ou testes seus quando possível. |
| **Limitações e riscos** | Onde a sua escolha falha, fica cara ou não escala. |
| **O que mudaria em outro cenário** | Que mudança nos dados ou nos requisitos faria você trocar de escolha. |

### Exemplo de forma (domínio fictício, não faz parte da prova)

> **Problema:** deduplicar 2 milhões de cadastros de clientes de uma rede de
> farmácias que chegam em CSV diário.
> **Escolha:** chave composta de CPF normalizado e data de nascimento, mantendo o registro mais recente.
> **Alternativas consideradas:** comparação aproximada de nomes.
> **Por que a escolha:** 98% dos registros têm CPF válido (medido em 50 mil
> linhas), a chave exata é determinística e roda em uma passada. A comparação aproximada custaria
> comparações quadráticas sem ganho para esses 98%.
> **Limitações e riscos:** os 2% sem CPF não são deduplicados; CPF digitado errado gera duplicata.
> **O que mudaria:** se a proporção sem CPF passasse de 10%, eu avaliaria combinar com comparação aproximada.

---

## wordcount
- **Problema:**
- **Escolha:**
- **Alternativas consideradas:**
- **Por que a escolha:**
- **Limitações e riscos:**
- **O que mudaria em outro cenário:**

## stream
(mesmos campos)

## NoSQL
(mesmos campos)

## RDD
(mesmos campos)

## SQL
(mesmos campos)

## ML
(mesmos campos)

## NLP
(- Limitações: sentimento só no total, não por categoria
- Outro cenário: cruzar reviews ↔ produtos via product_id

## DW
(mesmos campos)

## visualização
(mesmos campos)

## pipeline integrado
(mesmos campos)

## api
(mesmos campos)

## Nuvem (AWS)

### Camadas (raw, silver, gold)
- Escolha: raw = arquivos originais sem alteração | silver = [sua definição] | gold = [sua definição]
- Alternativa: [ex.: ir direto do raw para a gold]
- Por quê: raw intocado → permite REPROCESSAR se uma regra da silver estiver errada,
  sem gerar os dados de novo
- Limitações: [ex.: 3 cópias dos dados no S3 → custo de armazenamento]

### Regras da silver e rejeitados
- Escolha: rejeitados → quarentena/ com coluna de motivo | meta: máx. 5% de rejeição
- Alternativa: descartar os inválidos
- Por quê: 5% = taxa medida [___%] na amostra + margem [___ pontos];
  quarentena permite auditar e reprocessar (descartar perde a evidência)
- Limitações: [ex.: limite único global pode esconder uma regra específica falhando muito]

### Tabelas gold
- Escolha: (1) receita por categoria | (2) funil por categoria (view → add_to_cart → purchase + taxa de conversão)
- Alternativa: [ex.: receita por dia, top produtos]
- Por quê: (1) responde onde está a receita | (2) responde em que etapa o gestor perde vendas
  → as duas servem ao foco de decisão comercial
- Limitações: [ex.: funil por evento, não por sessão de usuário]

### Workers
- Escolha: 2 × G.1X, meta ≤ 10 min até SUCCEEDED
- Alternativa: 5 × G.1X / G.2X
- Por quê: tamanho do dataset [___ GB] | custo = DPUs × horas × US$ 0,44 (Glue 4.0) | plano B: subir para 5
- Limitações: não serve para 1 TB; partida fixa do Glue pesa mais em volume pequeno

### Bucket (alternativa ao aws_s3_bucket): [PENDENTE: pesquisar]
### Organização física no Athena: [PENDENTE: testar]