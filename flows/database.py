import os

import psycopg


def conectar():
    url = os.environ.get("CALANGO_DATABASE_URL")
    if not url:
        raise RuntimeError("CALANGO_DATABASE_URL não configurada")
    return psycopg.connect(url)


def criar_tabelas() -> None:
    comandos = """
    CREATE TABLE IF NOT EXISTS coleta_execucoes (
      run_id UUID PRIMARY KEY, data_referencia DATE NOT NULL, prefect_flow_run_id TEXT,
      status TEXT NOT NULL, total_municipios INTEGER NOT NULL,
      municipios_falha INTEGER NOT NULL DEFAULT 0, criado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
      finalizado_em TIMESTAMPTZ
    );
    CREATE TABLE IF NOT EXISTS clima_municipios (
      run_id UUID NOT NULL REFERENCES coleta_execucoes(run_id), municipio TEXT NOT NULL, uf TEXT NOT NULL,
      latitude DOUBLE PRECISION NOT NULL, longitude DOUBLE PRECISION NOT NULL,
      chuva_30d DOUBLE PRECISION, chuva_previsao_7d DOUBLE PRECISION,
      temperatura_open_meteo DOUBLE PRECISION, temperatura_openweather DOUBLE PRECISION,
      diferenca_temperatura DOUBLE PRECISION, suspeito BOOLEAN,
      status TEXT NOT NULL, motivo_falha TEXT,
      PRIMARY KEY (run_id, municipio, uf)
    );
    CREATE TABLE IF NOT EXISTS decisoes_apolices (
      run_id UUID NOT NULL REFERENCES coleta_execucoes(run_id), apolice TEXT NOT NULL,
      municipio TEXT NOT NULL, uf TEXT NOT NULL, cultura TEXT NOT NULL,
      decisao TEXT NOT NULL, valor_indenizacao NUMERIC(14,2), justificativa TEXT NOT NULL,
      status_clima TEXT, suspeito BOOLEAN, chuva_30d DOUBLE PRECISION,
      chuva_previsao_7d DOUBLE PRECISION, limite_chuva_mm DOUBLE PRECISION,
      valor_segurado NUMERIC(14,2), fator NUMERIC(8,4),
      criado_em TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (run_id, apolice)
    );
    CREATE TABLE IF NOT EXISTS indenizacao_execucoes (
      indenizacao_run_id UUID PRIMARY KEY, run_id UUID NOT NULL UNIQUE REFERENCES coleta_execucoes(run_id),
      prefect_flow_run_id TEXT, status TEXT NOT NULL,
      criado_em TIMESTAMPTZ NOT NULL DEFAULT now(), finalizado_em TIMESTAMPTZ
    );
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS status_clima TEXT;
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS suspeito BOOLEAN;
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS chuva_30d DOUBLE PRECISION;
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS chuva_previsao_7d DOUBLE PRECISION;
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS limite_chuva_mm DOUBLE PRECISION;
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS valor_segurado NUMERIC(14,2);
    ALTER TABLE decisoes_apolices ADD COLUMN IF NOT EXISTS fator NUMERIC(8,4);
    CREATE INDEX IF NOT EXISTS idx_coleta_data ON coleta_execucoes(data_referencia, criado_em DESC);
    """
    with conectar() as conn:
        conn.execute(comandos)

