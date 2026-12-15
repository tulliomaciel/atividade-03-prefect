# Atividade 03 — Prefect

Projeto da disciplina Orquestração de Workflows, do curso Engenharia de Inteligência Artificial e MLOps da PUC Minas.

Aluno: Túllio Maciel da Silva  
Professor: Reinaldo Carlos Mendes

## Arquitetura

O Prefect Server 3.7.6 usa PostgreSQL e entrega as execuções ao work pool `calango-agro`. Dois workers Docker compartilham a mesma imagem, que contém os flows. O PostgreSQL também armazena as coletas climáticas e as decisões, permitindo que coleta e indenização rodem em workers diferentes.

O flow de coleta consulta uma vez cada um dos 20 municípios, em paralelo com `.submit()`. Cada task consulta Open-Meteo e OpenWeatherMap, possui retries e registra uma falha sanitizada sem interromper os demais municípios. Mais de 20% de falhas faz o flow terminar em `Failed`.

Uma Automation reage somente ao estado `Completed` do deployment de coleta e executa o deployment independente de indenização. Esse segundo flow recupera no PostgreSQL a coleta concluída ainda não processada. Ele não possui agendamento próprio.

## Como subir

Pré-requisitos: Docker Desktop ativo e portas 4200 e 5432 livres.

```powershell
Copy-Item .env.example .env
# edite apenas a senha local do PostgreSQL
docker compose -f docker-compose.scheduler.yml up -d
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=2
```

A interface fica em <http://localhost:4200>. O host local precisa permanecer ligado para este laboratório; a arquitetura permite mover workers e servidor para máquinas distintas, mas isso não constitui alta disponibilidade no Docker local.

## Secret Block

Nunca coloque a chave no código ou em arquivos. Com o server ativo:

```powershell
docker compose -f docker-compose.worker.yml run --rm -it prefect-worker python configure_secret.py
```

Cole uma chave válida do OpenWeatherMap quando solicitado. O valor não é ecoado e fica mascarado na interface.

## Deployments e Automation

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
docker compose -f docker-compose.worker.yml run --rm prefect-worker python create_automation.py
```

`coleta-diaria` roda diariamente às 06:00 em `America/Sao_Paulo`. `indenizacao-por-automation` não possui agenda. A Automation só reage a `Completed` da coleta; uma coleta `Failed` não dispara indenização.

Para executar manualmente:

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker prefect deployment run "coleta-climatica-calango/coleta-diaria"
```

## Persistência e auditoria

As tabelas `coleta_execucoes`, `clima_municipios`, `indenizacao_execucoes` e `decisoes_apolices` ficam no mesmo PostgreSQL persistente do laboratório, no volume nomeado `atividade03_postgres`. Cada coleta e execução de indenização recebe um UUID. A reserva transacional impede que duas execuções processem a mesma coleta. Cada decisão preserva chuva, previsão, limite, valor segurado e fator efetivamente usados, além do vínculo com a coleta, permitindo reproduzir o cálculo. As chaves primárias e restrições únicas evitam duplicidades indevidas.

Para conferir resultados sem mostrar credenciais:

```powershell
docker exec atividade03-postgres psql -U prefect -d prefect -c "select data_referencia,status,total_municipios,municipios_falha from coleta_execucoes order by criado_em desc limit 5;"
docker exec atividade03-postgres psql -U prefect -d prefect -c "select decisao,count(*),sum(valor_indenizacao) from decisoes_apolices group by decisao;"
```

## Decisões para os seis problemas

1. **Consultas sequenciais e lentas:** uma task por município, submetida em paralelo pelo próprio Prefect; não há threads manuais nem consultas repetidas por apólice.
2. **Uma falha interrompendo toda a coleta:** retries por município e registro individual de falha; o flow só falha integralmente acima de 20%.
3. **Ausência de coleta com notebook desligado:** server, agenda e workers foram separados em containers. No laboratório local o host ainda precisa estar ligado; numa implantação real esses containers podem ficar em infraestrutura permanente.
4. **Pagamentos indevidos por dados inconsistentes:** temperaturas de duas fontes são comparadas; diferença superior a 3 °C ou falha envia todas as apólices do município para conferência manual, sem indenização ou alerta.
5. **Falta de histórico:** entradas, falhas, temperaturas, chuvas, decisões e valores são preservados no PostgreSQL por data e UUID da execução.
6. **Chave exposta:** a API key existe somente no Secret Block `openweathermap-api-key`; erros HTTP são sanitizados e não imprimem a URL com a chave.

## Regras de decisão

A ordem é: conferência manual; indenização se `acumulado < limite`; alerta se `limite ≤ acumulado ≤ 1,2 × limite` e previsão `< 5 mm`; sem ocorrência. Ausência de dado nunca é transformada em zero.

## Testes

Os testes unitários cobrem diferença igual e superior a 3 °C, quatro e cinco municípios com falha, limites de chuva, 120%, previsão igual e inferior a 5 mm, conferência manual e cálculo da indenização:

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker pytest -q
```

Os testes integrados e suas evidências reais estão documentados em `evidencias.pdf`.

Execução final validada em 15/12/2026:

- coleta `airborne-whippet`: `Completed`, 20 municípios, 0 falhas e 7 suspeitos;
- indenização `super-ermine`: disparada pela Automation e finalizada como `Completed`;
- 40 apólices decididas: 8 indenizações (R$ 237.250,00), 14 conferências manuais e 18 sem ocorrência;
- teste de falha generalizada: 20 falhas após retries, coleta `Failed` e nenhum disparo da indenização;
- 9 testes unitários aprovados.

## Integridade acadêmica e uso de IA

Não foi localizada uma regra pública específica desta disciplina que autorize ou proíba IA nesta atividade. Materiais públicos da PUC Minas sobre integridade acadêmica orientam transparência, atribuição da ferramenta e respeito aos limites definidos pelo professor e pelo programa; um código publicado pelo Programa de Pós-Graduação em Educação é mais restritivo para atividades avaliativas, mas não foi presumido como regra deste curso. O aluno deve revisar integralmente o trabalho, confirmar com o professor se é necessário declarar o apoio de IA e continua responsável pelo conteúdo e pelo envio no Canvas. Referência consultada: <https://www.pucminas.br/pos/educacao/Documentos%20Gerais/Documentos-Portarias-Atos/CodigodeIntegridadeUsoIAG_versao2024_240711_152519.pdf>.

