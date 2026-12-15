# Atividade 03 - Prefect

Projeto da disciplina Orquestração de Workflows, do curso Engenharia de Inteligência Artificial e MLOps da PUC Minas.

Aluno: Túllio Maciel da Silva  
Professor: Reinaldo Carlos Mendes

## O que o projeto faz

O projeto possui dois flows independentes:

1. `coleta-climatica-calango`: consulta Open-Meteo e OpenWeatherMap para os 20 municípios da carteira.
2. `indenizacao-calango`: calcula a decisão das 40 apólices usando a última coleta concluída e ainda não processada.

A coleta usa uma task por município com `.submit()`, retries e tratamento individual de falhas. Cada município é consultado uma única vez, mesmo quando possui mais de uma apólice. Se mais de 20% dos municípios falharem, a coleta termina como `Failed`.

Uma Automation do Prefect dispara o flow de indenização somente quando o deployment da coleta termina como `Completed`. O flow de indenização não possui agendamento próprio.

## Arquitetura

- Prefect Server 3.7.6 e PostgreSQL em Docker;
- work pool `calango-agro` com dois workers;
- código dos flows dentro da imagem dos workers;
- Secret Block `openweathermap-api-key` para a chave do OpenWeatherMap;
- PostgreSQL compartilhado para as coletas e decisões das apólices.

O ambiente local depende de o computador e o Docker Desktop permanecerem ligados. Server e workers estão separados em containers, portanto podem ser movidos para máquinas distintas em uma implantação permanente.

## Como executar

Pré-requisitos: Docker Desktop ativo e portas 4200 e 5432 livres.

```powershell
Copy-Item .env.example .env
# Edite POSTGRES_PASSWORD no arquivo .env

docker compose -f docker-compose.scheduler.yml up -d
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=2
```

A interface do Prefect fica em <http://localhost:4200>.

### Configurar o Secret Block

Nunca coloque a API key no código ou em arquivos do repositório.

```powershell
docker compose -f docker-compose.worker.yml run --rm -it prefect-worker python configure_secret.py
```

O script solicita a chave sem exibi-la e salva o Secret Block com o nome `openweathermap-api-key`.

### Criar os deployments e a Automation

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
docker compose -f docker-compose.worker.yml run --rm prefect-worker python create_automation.py
```

O deployment `coleta-diaria` roda às 06:00 no timezone `America/Sao_Paulo`. O deployment `indenizacao-por-automation` não possui agenda.

Para iniciar uma coleta manual:

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker prefect deployment run "coleta-climatica-calango/coleta-diaria"
```

## Regras aplicadas

- diferença de temperatura maior que 3 °C: município suspeito;
- município suspeito ou com falha: conferência manual, sem indenização e sem alerta;
- `chuva_30d < limite`: indenização igual a `valor_segurado × fator`;
- `limite ≤ chuva_30d ≤ 1,2 × limite` e previsão menor que 5 mm: alerta;
- demais casos: sem ocorrência.

A chuva histórica cobre os 30 dias anteriores à data da coleta. A previsão cobre a data da coleta e os seis dias seguintes.

## Persistência e auditoria

Os dados ficam nas tabelas:

- `coleta_execucoes`: data, estado e quantidade de falhas de cada coleta;
- `clima_municipios`: chuva, temperaturas, diferença entre fontes, falhas e municípios suspeitos;
- `indenizacao_execucoes`: vínculo entre a coleta e a execução da indenização;
- `decisoes_apolices`: decisão e valores usados para cada apólice.

Cada execução recebe um UUID. A tabela `indenizacao_execucoes` impede que a mesma coleta seja processada duas vezes. Como os dados ficam no PostgreSQL, coleta e indenização podem rodar em containers diferentes.

## Decisões para os problemas do enunciado

1. **Consultas lentas:** as tasks dos municípios são submetidas em paralelo pelo Prefect.
2. **Uma falha interrompia tudo:** cada município possui retries e tratamento de erro. A coleta só falha por completo acima de 20% de falhas.
3. **Notebook desligado:** a coleta possui deployment agendado no Prefect. No laboratório local, o Docker ainda precisa permanecer ligado.
4. **Pagamento com dado inconsistente:** as temperaturas das duas fontes são comparadas. Município suspeito ou com falha vai para conferência manual.
5. **Falta de histórico:** os dados climáticos e as decisões ficam identificados por data e UUID no PostgreSQL.
6. **Chave exposta:** a chave fica somente no Secret Block. Erros HTTP são tratados sem registrar a URL que contém a chave.

## Testes e execução validada

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker pytest -q
```

Resultados verificados em 15/12/2026:

- 9 testes unitários aprovados;
- coleta real com 20 municípios, 0 falhas e 7 suspeitos;
- 40 apólices: 8 indenizações, 14 conferências manuais e 18 sem ocorrência;
- total indenizado: R$ 237.250,00;
- teste de falha generalizada com 20 falhas, estado `Failed` e nenhum disparo da indenização.

Os prints dessas execuções estão em `evidencias.pdf`.

## Assistência de IA

O projeto contou com assistência de IA na implementação e na revisão. A orientação pública localizada sobre IA é específica do Programa de Pós-Graduação em Educação da PUC Minas e não foi tratada como regra geral deste curso. Antes da entrega, o aluno deve confirmar os limites definidos pelo professor e fazer a declaração de uso caso ela seja solicitada. Referência: <https://www.pucminas.br/pos/educacao/Documentos%20Gerais/Documentos-Portarias-Atos/CodigodeIntegridadeUsoIAG_versao2024_240711_152519.pdf>.
