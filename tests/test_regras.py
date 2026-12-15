import pytest

from flows.regras import decidir_apolice, excedeu_limite_falhas, municipio_suspeito


def testar_temperatura_igual_tres_nao_suspeita():
    assert municipio_suspeito(20, 23) is False


def testar_temperatura_acima_tres_suspeita():
    assert municipio_suspeito(20, 23.01) is True


def testar_quatro_falhas_permitidas_e_cinco_reprovadas():
    assert excedeu_limite_falhas(4, 20) is False
    assert excedeu_limite_falhas(5, 20) is True


@pytest.mark.parametrize("chuva,previsao,esperado", [(99,10,"INDENIZACAO"),(100,4.99,"ALERTA"),(120,4.99,"ALERTA"),(120,5,"SEM_OCORRENCIA")])
def testar_fronteiras(chuva, previsao, esperado):
    decisao, valor, _ = decidir_apolice(status_clima="sucesso", suspeito=False, chuva_30d=chuva,
        previsao_7d=previsao, limite=100, valor_segurado=1000, fator=.25)
    assert decisao == esperado
    assert valor == (250 if esperado == "INDENIZACAO" else None)


@pytest.mark.parametrize("status,suspeito", [("falha",False),("sucesso",True)])
def testar_falha_ou_suspeita_vai_para_conferencia(status, suspeito):
    decisao, valor, _ = decidir_apolice(status_clima=status, suspeito=suspeito, chuva_30d=0,
        previsao_7d=0, limite=100, valor_segurado=1000, fator=.25)
    assert decisao == "CONFERENCIA_MANUAL" and valor is None

