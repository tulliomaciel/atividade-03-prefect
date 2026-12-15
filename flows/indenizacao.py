from __future__ import annotations

import csv
import os
import uuid
from pathlib import Path

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.context import get_run_context

from flows.database import conectar, criar_tabelas
from flows.regras import decidir_apolice

CARTEIRA = Path(os.environ.get("CARTEIRA_CSV", Path(__file__).parents[1] / "carteira.csv"))


@task
def carregar_insumos(coleta_run_id: str | None, prefect_flow_run_id: str | None) -> tuple[str, str, list[dict], list[dict]]:
    with CARTEIRA.open(encoding="utf-8-sig", newline="") as arquivo:
        carteira = list(csv.DictReader(arquivo))
    with conectar() as conn:
        with conn.transaction():
            if coleta_run_id is None:
                linha = conn.execute("""SELECT c.run_id FROM coleta_execucoes c
                    WHERE c.status='concluida'
                      AND NOT EXISTS (SELECT 1 FROM indenizacao_execucoes i WHERE i.run_id=c.run_id)
                    ORDER BY c.criado_em ASC FOR UPDATE SKIP LOCKED LIMIT 1""").fetchone()
                if not linha:
                    raise RuntimeError("Nenhuma coleta concluída e ainda não processada")
                coleta_run_id = str(linha[0])
            indenizacao_run_id = str(uuid.uuid4())
            inserida = conn.execute("""INSERT INTO indenizacao_execucoes
                (indenizacao_run_id,run_id,prefect_flow_run_id,status) VALUES (%s,%s,%s,'executando')
                ON CONFLICT (run_id) DO NOTHING RETURNING indenizacao_run_id""",
                (indenizacao_run_id, coleta_run_id, prefect_flow_run_id)).fetchone()
            if not inserida:
                raise RuntimeError("A coleta já foi reservada ou processada por outra execução")
        clima = conn.execute("SELECT municipio,uf,chuva_30d,chuva_previsao_7d,suspeito,status FROM clima_municipios WHERE run_id=%s", (coleta_run_id,)).fetchall()
    mapa = [{"municipio":r[0],"uf":r[1],"chuva_30d":r[2],"chuva_previsao_7d":r[3],"suspeito":r[4],"status":r[5]} for r in clima]
    return coleta_run_id, indenizacao_run_id, carteira, mapa


@flow(name="indenizacao-calango")
def calcular_indenizacoes(coleta_run_id: str | None = None) -> str:
    logger = get_run_logger()
    criar_tabelas()
    try:
        prefect_flow_run_id = str(get_run_context().flow_run.id)
    except Exception:
        prefect_flow_run_id = None
    run_id, indenizacao_run_id, carteira, clima = carregar_insumos(coleta_run_id, prefect_flow_run_id)
    por_municipio = {(i["municipio"], i["uf"]): i for i in clima}
    contagens = {"INDENIZACAO":0,"ALERTA":0,"CONFERENCIA_MANUAL":0,"SEM_OCORRENCIA":0}
    total_indenizado = 0.0
    listas = {chave: [] for chave in contagens}
    try:
        with conectar() as conn:
            for apolice in carteira:
                dado = por_municipio.get((apolice["municipio"], apolice["uf"]), {"status":"falha","suspeito":None,"chuva_30d":None,"chuva_previsao_7d":None})
                decisao, valor, justificativa = decidir_apolice(status_clima=dado["status"], suspeito=dado["suspeito"],
                    chuva_30d=dado["chuva_30d"], previsao_7d=dado["chuva_previsao_7d"], limite=float(apolice["limite_chuva_mm"]),
                    valor_segurado=float(apolice["valor_segurado"]), fator=float(apolice["fator"]))
                conn.execute("""INSERT INTO decisoes_apolices
                    (run_id,apolice,municipio,uf,cultura,decisao,valor_indenizacao,justificativa,
                     status_clima,suspeito,chuva_30d,chuva_previsao_7d,limite_chuva_mm,valor_segurado,fator)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (run_id,apolice) DO UPDATE SET decisao=EXCLUDED.decisao,
                    valor_indenizacao=EXCLUDED.valor_indenizacao, justificativa=EXCLUDED.justificativa,
                    status_clima=EXCLUDED.status_clima, suspeito=EXCLUDED.suspeito,
                    chuva_30d=EXCLUDED.chuva_30d, chuva_previsao_7d=EXCLUDED.chuva_previsao_7d,
                    limite_chuva_mm=EXCLUDED.limite_chuva_mm, valor_segurado=EXCLUDED.valor_segurado,
                    fator=EXCLUDED.fator""",
                    (run_id,apolice["apolice"],apolice["municipio"],apolice["uf"],apolice["cultura"],decisao,valor,justificativa,
                     dado["status"],dado["suspeito"],dado["chuva_30d"],dado["chuva_previsao_7d"],apolice["limite_chuva_mm"],
                     apolice["valor_segurado"],apolice["fator"]))
                contagens[decisao] += 1
                listas[decisao].append(apolice["apolice"])
                total_indenizado += float(valor or 0)
            conn.execute("UPDATE indenizacao_execucoes SET status='concluida',finalizado_em=now() WHERE indenizacao_run_id=%s", (indenizacao_run_id,))
    except Exception:
        with conectar() as conn:
            conn.execute("UPDATE indenizacao_execucoes SET status='falhou',finalizado_em=now() WHERE indenizacao_run_id=%s", (indenizacao_run_id,))
        raise
    logger.info("Decisões de 40 apólices: indenizações=%d (R$ %.2f), alertas=%d, conferência manual=%d, sem ocorrência=%d",
                contagens["INDENIZACAO"], total_indenizado, contagens["ALERTA"], contagens["CONFERENCIA_MANUAL"], contagens["SEM_OCORRENCIA"])
    logger.info("Apólices indenizadas: %s", listas["INDENIZACAO"] or "nenhuma")
    logger.info("Apólices em alerta: %s", listas["ALERTA"] or "nenhuma")
    logger.info("Apólices em conferência manual: %s", listas["CONFERENCIA_MANUAL"] or "nenhuma")
    create_markdown_artifact(
        key="auditoria-calango-agro",
        description="Resumo persistido da execução diária para auditoria.",
        markdown=f"""# Auditoria da execução

- Coleta: `{run_id}`
- Execução de indenização: `{indenizacao_run_id}`
- Armazenamento compartilhado: PostgreSQL, tabelas `coleta_execucoes`, `clima_municipios`, `indenizacao_execucoes` e `decisoes_apolices`
- Apólices decididas: {sum(contagens.values())}
- Indenizações: {contagens['INDENIZACAO']}
- Alertas: {contagens['ALERTA']}
- Conferências manuais: {contagens['CONFERENCIA_MANUAL']}
- Sem ocorrência: {contagens['SEM_OCORRENCIA']}
- Total indenizado: R$ {total_indenizado:,.2f}
""",
    )
    return run_id

