from pathlib import Path

from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer


RAIZ = Path(__file__).parent
CAPTURAS = RAIZ / "capturas"
SAIDA = RAIZ.parent / "evidencias.pdf"


EVIDENCIAS = [
    ("01_dashboard.png", "1. Prefect Server em execução e painel com o work pool ativo."),
    ("01b_docker_desktop.png", "2. Docker Desktop com Prefect Server, PostgreSQL e dois workers em execução."),
    ("02_work_pool.png", "3. Work pool calango-agro com os workers Online."),
    ("03_secret.png", "4. Secret Block openweathermap-api-key com valor mascarado."),
    ("04_schedule.png", "5. Deployment da coleta com agenda diária às 06:00."),
    ("04b_timezone.png", "6. Configuração do schedule no timezone America/Sao_Paulo."),
    ("05_success_run.png", "7. Coleta real concluída, com tasks dos 20 municípios executadas concorrentemente."),
    ("06_collection_logs.png", "8. Logs reais com totais e identificação de municípios suspeitos e com falha."),
    ("07_automation.png", "9. Automation habilitada: coleta Completed dispara o deployment de indenização."),
    ("08_indemnity_run.png", "10. Flow de indenização disparado pela Automation."),
    ("09_decision_logs.png", "11. Logs das indenizações, alertas e conferências manuais das 40 apólices."),
    ("10_failed_run.png", "12. Coleta Failed no teste de falha generalizada, após retries."),
    ("11_no_indemnity.png", "13. Histórico sem disparo de indenização para a coleta Failed."),
    ("12_audit_artifact.png", "14. Artifact com o resultado persistido no PostgreSQL e os identificadores de auditoria."),
]


def rodape(canvas, documento):
    canvas.saveState()
    canvas.setFont("Helvetica", 9)
    canvas.drawCentredString(A4[0] / 2, 1.0 * cm, f"Página {documento.page}")
    canvas.restoreState()


def imagem_ajustada(caminho: Path) -> Image:
    img = Image(str(caminho))
    max_largura = 17.0 * cm
    max_altura = 21.5 * cm
    escala = min(max_largura / img.imageWidth, max_altura / img.imageHeight)
    img.drawWidth = img.imageWidth * escala
    img.drawHeight = img.imageHeight * escala
    return img


def main():
    ausentes = [nome for nome, _ in EVIDENCIAS if not (CAPTURAS / nome).exists()]
    if ausentes:
        raise SystemExit("Capturas ausentes: " + ", ".join(ausentes))

    estilos = getSampleStyleSheet()
    normal = ParagraphStyle("NormalArial", parent=estilos["Normal"], fontName="Helvetica", fontSize=11, leading=15)
    titulo = ParagraphStyle("TituloArial", parent=estilos["Title"], fontName="Helvetica-Bold", fontSize=16, leading=20, alignment=TA_CENTER)
    subtitulo = ParagraphStyle("SubtituloArial", parent=normal, fontName="Helvetica-Bold", fontSize=12, leading=16)
    doc = SimpleDocTemplate(str(SAIDA), pagesize=A4, rightMargin=2 * cm, leftMargin=2 * cm, topMargin=1.8 * cm, bottomMargin=1.8 * cm)
    historia = [
        Paragraph("Atividade 03 - Prefect - Evidências", titulo),
        Spacer(1, 0.4 * cm),
        Paragraph("Aluno: Túllio Maciel da Silva", normal),
        Paragraph("Instituição: PUC Minas", normal),
        Paragraph("Curso: Engenharia de Inteligência Artificial e MLOps", normal),
        Paragraph("Disciplina: Orquestração de Workflows", normal),
        Paragraph("Professor: Reinaldo Carlos Mendes", normal),
        Spacer(1, 0.5 * cm),
        Paragraph("As imagens a seguir são capturas reais do ambiente executado localmente. Credenciais foram mantidas mascaradas.", normal),
        PageBreak(),
    ]
    for indice, (nome, legenda) in enumerate(EVIDENCIAS):
        historia.append(Paragraph(legenda, subtitulo))
        historia.append(Spacer(1, 0.25 * cm))
        historia.append(imagem_ajustada(CAPTURAS / nome))
        if indice != len(EVIDENCIAS) - 1:
            historia.append(PageBreak())
    doc.build(historia, onFirstPage=rodape, onLaterPages=rodape)
    print(SAIDA)


if __name__ == "__main__":
    main()
