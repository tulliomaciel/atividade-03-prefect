from __future__ import annotations

import csv
import os
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.context import get_run_context

from flows.database import conectar, criar_tabelas
from flows.regras import excedeu_limite_falhas, municipio_suspeito

CARTEIRA = Path(os.environ.get("CARTEIRA_CSV", Path(__file__).parents[1] / "carteira.csv"))
TIMEZONE = ZoneInfo("America/Sao_Paulo")


def ler_carteira() -> list[dict]:
    with CARTEIRA.open(encoding="utf-8-sig", newline="") as arquivo:
        return list(csv.DictReader(arquivo))


def municipios_unicos(carteira: list[dict]) -> list[dict]:
    unicos = {}
    for item in carteira:
        chave = (item["municipio"], item["uf"])
        coordenadas = (float(item["latitude"]), float(item["longitude"]))
        if chave in unicos and (unicos[chave]["latitude"], unicos[chave]["longitude"]) != coordenadas:
            raise ValueError(f"Coordenadas divergentes para {chave[0]}/{chave[1]}")
        unicos[chave] = {"municipio": chave[0], "uf": chave[1], "latitude": coordenadas[0], "longitude": coordenadas[1]}
    return list(unicos.values())


def erro_sanitizado(exc: Exception) -> str:
    texto = str(exc).replace("appid", "credencial")
    if "http" in texto.lower() or len(texto) > 180:
        return f"{type(exc).__name__}: falha de comunicação com a fonte"
    return f"{type(exc).__name__}: {texto}"


def obter_json(url: str, params: dict, *, fonte: str) -> dict:
    try:
        resposta = requests.get(url, params=params, timeout=30)
    except requests.RequestException as exc:
        raise RuntimeError(f"{fonte}: erro de conexão") from exc
    if resposta.status_code != 200:
        raise RuntimeError(f"{fonte}: HTTP {resposta.status_code}")
    try:
        return resposta.json()
    except ValueError as exc:
        raise RuntimeError(f"{fonte}: resposta JSON inválida") from exc


@task(retries=3, retry_delay_seconds=[2, 5, 10], task_run_name="captura-{municipio[municipio]}-{municipio[uf]}")
def capturar_municipio(municipio: dict, data_referencia: str) -> dict:
    logger = get_run_logger()
    referencia = date.fromisoformat(data_referencia)
    logger.info("Capturando %s/%s", municipio["municipio"], municipio["uf"])
    meteo = obter_json("https://api.open-meteo.com/v1/forecast", {
        "latitude": municipio["latitude"], "longitude": municipio["longitude"],
        "past_days": 30, "forecast_days": 7, "daily": "precipitation_sum",
        "current": "temperature_2m", "timezone": "America/Sao_Paulo",
    }, fonte="Open-Meteo")
    dias = meteo.get("daily", {}).get("time", [])
    chuvas = meteo.get("daily", {}).get("precipitation_sum", [])
    mapa_chuva = dict(zip(dias, chuvas, strict=True))
    historico = [(referencia - timedelta(days=i)).isoformat() for i in range(30, 0, -1)]
    previsao = [(referencia + timedelta(days=i)).isoformat() for i in range(7)]
    faltantes = [dia for dia in historico + previsao if dia not in mapa_chuva or mapa_chuva[dia] is None]
    if faltantes:
        raise RuntimeError(f"Open-Meteo: datas ausentes ({len(faltantes)})")
    temperatura_meteo = meteo.get("current", {}).get("temperature_2m")
    if temperatura_meteo is None:
        raise RuntimeError("Open-Meteo: temperatura atual ausente")

    chave = Secret.load("openweathermap-api-key").get()
    owm = obter_json("https://api.openweathermap.org/data/2.5/weather", {
        "lat": municipio["latitude"], "lon": municipio["longitude"], "units": "metric", "appid": chave,
    }, fonte="OpenWeatherMap")
    temperatura_owm = owm.get("main", {}).get("temp")
    if temperatura_owm is None:
        raise RuntimeError("OpenWeatherMap: temperatura atual ausente")
    diferenca = abs(float(temperatura_meteo) - float(temperatura_owm))
    return {**municipio, "chuva_30d": round(sum(float(mapa_chuva[d]) for d in historico), 2),
            "chuva_previsao_7d": round(sum(float(mapa_chuva[d]) for d in previsao), 2),
            "temperatura_open_meteo": float(temperatura_meteo), "temperatura_openweather": float(temperatura_owm),
            "diferenca_temperatura": round(diferenca, 2), "suspeito": municipio_suspeito(float(temperatura_meteo), float(temperatura_owm)),
            "status": "sucesso", "motivo_falha": None}


@flow(name="coleta-climatica-calango", log_prints=False)
def coleta_climatica(data_referencia: str | None = None) -> str:
    logger = get_run_logger()
    referencia = date.fromisoformat(data_referencia) if data_referencia else datetime.now(TIMEZONE).date()
    carteira = ler_carteira()
    municipios = municipios_unicos(carteira)
    run_id = str(uuid.uuid4())
    try:
        prefect_id = str(get_run_context().flow_run.id)
    except Exception:
        prefect_id = None
    criar_tabelas()
    with conectar() as conn:
        conn.execute("INSERT INTO coleta_execucoes(run_id,data_referencia,prefect_flow_run_id,status,total_municipios) VALUES (%s,%s,%s,'executando',%s)",
                     (run_id, referencia, prefect_id, len(municipios)))

    futuros = {futuro: municipio for municipio in municipios for futuro in [capturar_municipio.submit(municipio, referencia.isoformat())]}
    resultados = []
    falhas = []
    for futuro, municipio in futuros.items():
        try:
            resultados.append(futuro.result())
        except Exception as exc:
            motivo = erro_sanitizado(exc)
            falha = {**municipio, "chuva_30d": None, "chuva_previsao_7d": None,
                     "temperatura_open_meteo": None, "temperatura_openweather": None,
                     "diferenca_temperatura": None, "suspeito": None, "status": "falha", "motivo_falha": motivo}
            resultados.append(falha)
            falhas.append(f"{municipio['municipio']}/{municipio['uf']}")

    with conectar() as conn:
        for item in resultados:
            conn.execute("""INSERT INTO clima_municipios(run_id,municipio,uf,latitude,longitude,chuva_30d,chuva_previsao_7d,
                temperatura_open_meteo,temperatura_openweather,diferenca_temperatura,suspeito,status,motivo_falha)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (run_id,municipio,uf) DO NOTHING""",
                (run_id,item["municipio"],item["uf"],item["latitude"],item["longitude"],item["chuva_30d"],item["chuva_previsao_7d"],
                 item["temperatura_open_meteo"],item["temperatura_openweather"],item["diferenca_temperatura"],item["suspeito"],item["status"],item["motivo_falha"]))
        status = "falhou" if excedeu_limite_falhas(len(falhas), len(municipios)) else "concluida"
        conn.execute("UPDATE coleta_execucoes SET status=%s, municipios_falha=%s, finalizado_em=now() WHERE run_id=%s", (status,len(falhas),run_id))
    suspeitos = [f"{i['municipio']}/{i['uf']}" for i in resultados if i["suspeito"] is True]
    logger.info("Municípios processados: %d; suspeitos: %d %s; falhas: %d %s", len(municipios), len(suspeitos), suspeitos, len(falhas), falhas)
    if excedeu_limite_falhas(len(falhas), len(municipios)):
        raise RuntimeError(f"Falha generalizada: {len(falhas)}/{len(municipios)} municípios falharam")
    return run_id

