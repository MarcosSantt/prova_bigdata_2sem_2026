# Relatório de uso de IA

## 1. Ferramenta e forma de uso

| Item | Descrição |
|---|---|
| Ferramenta | **Claude Code** (interface de linha de comando da Anthropic), modelo **Claude Opus 5.5** |
| Modo de uso | Agente com acesso ao terminal da minha máquina: lia arquivos, escrevia código e documentos, executava comandos (Docker, testes, Terraform, AWS CLI) e me mostrava os resultados |
| Sessões | Uma sessão contínua em 09/12/2026, das ~21:28 às ~22:28 |
| Registro detalhado | [`docs/registro_ia/sessao-2026-12-09.md`](registro_ia/sessao-2026-12-09.md) (linha do tempo, erros e verificações), com ponteiro em `docs/ia/` |

## 2. O que a IA fez

O uso foi **amplo**. A ferramenta produziu a maior parte do código e o primeiro
texto dos documentos, a partir das minhas instruções e do enunciado:

| Parte | Participação da IA |
|---|---|
| Planejamento e desenho de arquitetura | Escreveu o `planejamento.md` e o desenho em Graphviz, com base no README e numa inspeção dos dados da amostra |
| Código dos 11 estágios, `run.sh`, `Dockerfile` | Escreveu o código, executou no container e corrigiu os problemas encontrados (hostname em rede isolada, `HOME` ausente) |
| Testes | Escreveu os testes (`tests/`), incluindo cálculos de referência independentes e dados inválidos para o job |
| Terraform, job Glue, scripts | Escreveu tudo e executou no Learner Lab com as credenciais temporárias que eu forneci |
| Evidências | Executou os comandos e gravou as saídas reais, com data/hora e mascaramento (`aws-lab/scripts/evidencia.sh`) |
| Documentação | Redigiu a primeira versão de todos os documentos, com números extraídos das execuções |
| Pesquisa de preços | Consultou as páginas de preços da AWS e o arquivo público *AWS Price List* |

**O que eu fiz:** defini o objetivo, as restrições (não alterar os dados, não
inventar evidências, separar o registro da IA), forneci o acesso ao Learner Lab,
acompanhei a execução e sou responsável pela revisão final do conteúdo entregue.

## 3. Como garanti que o resultado é verdadeiro

A regra principal foi: **nenhum número entra na documentação sem vir de uma
execução**. Na prática:

- **Resultados de código:** a correção é automática e eu não recebo os
  gabaritos, então cada estágio é conferido por um teste contra um cálculo
  independente, escrito de outra forma (por exemplo, `Counter` contra o
  MapReduce, pandas contra o Spark SQL). Os testes rodam no mesmo container que a
  correção usa, **sem rede**.
- **Nuvem:** todas as evidências são saídas reais de comandos no Learner Lab,
  gravadas pelo script no momento da execução, com data e hora. Quando uma
  consulta falhou por conexão (job de 2 workers), a falha ficou registrada no
  histórico e a evidência foi regravada depois, com novo horário.
- **Números nos documentos:** saem de scripts versionados
  (`scripts/analise_resultados.py`, `scripts/testar_modelo_dimensional.py`,
  `scripts/graficos.py`) ou das evidências, e podem ser reproduzidos.

## 4. Erros da IA que foram detectados

| Erro | Como foi detectado | Correção |
|---|---|---|
| Valor de `pct_share` escrito no `api.md` sem ser medido (48,75 em vez de 48,76) | Execução real da API e comparação das respostas | Exemplos substituídos pelas respostas reais |
| Detecção de JSON malformado no job dependia de `from_json` devolver nulo, o que não acontece no Spark 3.5 | Teste com registros inválidos falhou | Detecção com `get_json_object` |
| Estágio `stream` com lotes fixos de 20 eventos (250 mil micro-lotes em escala) | Revisão do desenho para o volume de 5 M | Tamanho de lote proporcional ao volume (máx. ~20 micro-lotes) |
| Execuções pesadas em paralelo esgotaram a memória da máquina (gerador morto por OOM) | Código de saída e arquivo ausente | Passos pesados executados um de cada vez; `features.parquet` gerado à parte |
| Exemplo de sentimento com vírgula, que contradizia a própria regra descrita | Revisão do texto | Exemplo corrigido |
| O mascaramento das evidências não cobria números de conta truncados (`568990...`) na saída do `terraform destroy` | Revisão da evidência antes do commit | Arquivo mascarado e nova regra no `evidencia.sh` |

Esses casos mostram o principal risco que percebi no uso da IA: ela escreve
com segurança coisas que ainda não verificou. Por isso a verificação por
execução foi tratada como obrigatória, e não como opcional.

## 5. Avaliação crítica do uso

**Onde ajudou:** acelerou muito a parte repetitiva (estrutura de pacote, testes,
Terraform, scripts de evidência) e manteve a execução na AWS dentro da janela de
4 horas do Learner Lab: do `apply` ao fim das consultas foram cerca de 25
minutos. Também sugeriu verificações que eu não teria feito de início, como
comparar a árvore de decisão com uma linha de base e rodar o job com 2 e 4
workers para justificar o dimensionamento com medição.

**Limites e riscos:**

- Com uso tão amplo, o risco é eu entregar algo que não domino. A
  documentação explica as decisões, e eu preciso conseguir defendê-las. Por isso
  a revisão final de cada documento é minha responsabilidade.
- A IA teve acesso a credenciais temporárias da AWS. Elas foram guardadas fora
  do repositório, nunca versionadas, e as evidências mascaram conta e chaves.
  Ainda assim, compartilhar credenciais com uma ferramenta é uma decisão que
  precisa ser consciente. As credenciais do Learner Lab expiram ao fim da sessão.
- Os preços e as regras da AWS mudam. A estimativa traz a data da consulta para
  que possa ser refeita.

**O que eu faria diferente:** pediria à ferramenta, desde o início, que
marcasse explicitamente qualquer número ainda não medido, para que nenhum
valor provisório chegasse a um documento.
