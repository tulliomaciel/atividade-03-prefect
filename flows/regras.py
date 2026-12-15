def municipio_suspeito(temperatura_meteo: float, temperatura_owm: float) -> bool:
    return abs(temperatura_meteo - temperatura_owm) > 3.0


def excedeu_limite_falhas(falhas: int, total: int) -> bool:
    return total > 0 and falhas / total > 0.20


def decidir_apolice(*, status_clima: str, suspeito: bool | None, chuva_30d: float | None,
                    previsao_7d: float | None, limite: float, valor_segurado: float,
                    fator: float) -> tuple[str, float | None, str]:
    if status_clima != "sucesso" or suspeito:
        return "CONFERENCIA_MANUAL", None, "Município suspeito ou com falha de captura."
    if chuva_30d is None or previsao_7d is None:
        return "CONFERENCIA_MANUAL", None, "Dados climáticos ausentes."
    if chuva_30d < limite:
        return "INDENIZACAO", round(valor_segurado * fator, 2), "Chuva acumulada estritamente abaixo do limite."
    if limite <= chuva_30d <= 1.2 * limite and previsao_7d < 5:
        return "ALERTA", None, "Acumulado até 120% do limite e previsão estritamente abaixo de 5 mm."
    return "SEM_OCORRENCIA", None, "Nenhuma regra de indenização ou alerta foi atendida."

