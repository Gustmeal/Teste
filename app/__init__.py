from flask import Flask
from flask_sqlalchemy import SQLAlchemy
from config import Config
from flask_login import current_user

db = SQLAlchemy()


def create_app():
    app = Flask(__name__)
    app.config.from_object(Config)

    db.init_app(app)

    # Adicionar filtros personalizados
    from app.utils.formatters import format_currency, format_number

    from app.utils.log_seguro import configurar_logging
    configurar_logging()

    @app.template_filter('br_currency')
    def br_currency_filter(value):
        return format_currency(value)

    @app.template_filter('br_number')
    def br_number_filter(value):
        return format_number(value)


    # Inicializar Flask-Login
    from app.auth.utils import init_login_manager
    init_login_manager(app)

    with app.app_context():
        # Importar todos os modelos antes de criar as tabelas
        from app.models.usuario import Usuario
        from app.models.edital import Edital
        from app.models.periodo import PeriodoAvaliacao
        from app.models.empresa_participante import EmpresaParticipante
        from app.models.empresa_responsavel import EmpresaResponsavel
        from app.models.criterio_selecao import CriterioSelecao
        from app.models.limite_distribuicao import LimiteDistribuicao
        from app.models.meta_avaliacao import MetaAvaliacao
        from app.models.audit_log import AuditLog
        from app.models.feedback import Feedback
        from app.models.mensagem import Mensagem
        from app.models.permissao_sistema import PermissaoSistema, PermissaoArea
        from app.models.deliberacao_pagamento import DeliberacaoPagamento
        from app.models.notificacao import Notificacao, NotificacaoVisualizacao
        from app.models.ocorrencias_faturamento import OcorrenciasFaturamento
        from app.models.custo_oportunidade import CustoOportunidade
        from app.models.mes_instrumento import MesInstrumento
        from app.models.custo_oportunidade_media import CustoOportunidadeMedia
        from app.models.selic import Selic
        from app.models.config_custo_oportunidade import ConfigCustoOportunidade
        from app.models.titulo_cvs import ResumoCVS
        from app.models.boletim_financeiro import BoletimFinanceiro
        from app.models.estrutura_boletim import EstruturaBoletim
        from app.models.relatorio_gestao_item import RelatorioGestaoItem
        from app.models.relatorio_resultado_financeiro import RelatorioResultadoFinanceiro
        from app.models.relatorio_consideracoes_item import RelatorioConsideracoesItem
        from app.models.cotas_fundos import CotasBBFae2, CotasBBExclusivo, CotasCaixaXXI
        from app.models.indices_anbima import IndiceAnbima
        from app.models.quadro_rentabilidade import QuadroRentabilidade
        from app.models.doc_catalogo import Aplicativo, Subaplicativo, TabelaDoc
        from app.models.auditoria_v2 import (AudRequisicao, AudAlteracao, AudAlteracaoCampo,
                                             AudComandoSql, AudEvento, AudAplicativo, AudConfig,
                                             AudTempoProcesso)
        from app.models.config_movimentacao_imovel import ConfigMovimentacaoImovel

        db.create_all()

    # Registrar blueprint para a página principal do GEINC
    from app.routes.main_routes import main_bp
    app.register_blueprint(main_bp)

    # Registrar o blueprint principal do credenciamento
    from app.routes.credenciamento_routes import credenciamento_bp
    app.register_blueprint(credenciamento_bp)

    # Registrar os outros blueprints com prefixo
    from app.routes.edital_routes import edital_bp
    app.register_blueprint(edital_bp)

    from app.routes.periodo_routes import periodo_bp
    app.register_blueprint(periodo_bp)

    from app.routes.meta_routes import meta_bp
    app.register_blueprint(meta_bp)

    from app.routes.limite_routes import limite_bp
    app.register_blueprint(limite_bp)

    from app.routes.empresa_routes import empresa_bp
    app.register_blueprint(empresa_bp)

    from app.auth.routes import auth_bp
    app.register_blueprint(auth_bp)

    from app.routes.audit_routes import audit_bp
    app.register_blueprint(audit_bp)

    from app.routes.feedback_routes import feedback_bp
    app.register_blueprint(feedback_bp)

    from app.routes.chat_routes import chat_bp
    app.register_blueprint(chat_bp)

    from app.routes.indicador_routes import indicador_bp
    app.register_blueprint(indicador_bp)

    # Registrar o blueprint do conversor de documentos
    from app.routes.converter_routes import converter_bp
    app.register_blueprint(converter_bp)

    # Registrar o blueprint de critérios
    from app.routes.criterio_routes import criterio_bp
    app.register_blueprint(criterio_bp)

    from app.routes.codigo_contabil_routes import codigo_contabil_bp
    app.register_blueprint(codigo_contabil_bp)

    from app.routes.vinculacao_dre_routes import vinculacao_dre_bp
    app.register_blueprint(vinculacao_dre_bp)

    from app.routes.vinculacao_routes import vinculacao_bp
    app.register_blueprint(vinculacao_bp)

    from app.routes.demonstrativo_routes import demonstrativo_bp
    app.register_blueprint(demonstrativo_bp)


    from app.models.permissao_sistema import PermissaoSistema
   
    from app.routes.sumov_routes import sumov_bp
    app.register_blueprint(sumov_bp)

    from app.routes.export_routes import export_bp
    app.register_blueprint(export_bp)

    from app.routes.demonstrativo_sucor_routes import demonstrativo_sucor_bp
    app.register_blueprint(demonstrativo_sucor_bp)

    from app.routes.pendencia_retencao_routes import pendencia_retencao_bp
    app.register_blueprint(pendencia_retencao_bp)

    from app.routes.cobrado_repassado_routes import cobrado_repassado_bp
    app.register_blueprint(cobrado_repassado_bp)

    from app.routes.depositos_judiciais_routes import depositos_judiciais_bp
    app.register_blueprint(depositos_judiciais_bp)

    from app.routes.relatorio_routes import relatorio_bp
    app.register_blueprint(relatorio_bp)

    #from app.routes.manual_routes import manual_bp
    #app.register_blueprint(manual_bp)

    from app.routes.caixa_emgea_routes import caixa_emgea_bp
    app.register_blueprint(caixa_emgea_bp)

    from app.routes.fatura_caixa_routes import fatura_caixa_bp
    app.register_blueprint(fatura_caixa_bp)

    from app.routes.demandas_routes import demandas_bp
    app.register_blueprint(demandas_bp)

    from app.routes.teletrabalho_routes import teletrabalho_bp
    app.register_blueprint(teletrabalho_bp)

    from app.routes.linha_tempo_routes import linha_tempo_bp
    app.register_blueprint(linha_tempo_bp)

    from app.routes.siscalculo_routes import siscalculo_bp
    app.register_blueprint(siscalculo_bp)

    from app.routes.notificacoes_routes import notificacoes_bp
    app.register_blueprint(notificacoes_bp)

    # Tabelas extras das notificações (sem permissão para criar, o módulo segue no modo básico)
    from app.utils.notificacoes import preparar_tabelas
    with app.app_context():
        preparar_tabelas()

    from app.routes.custo_oportunidade_routes import custo_oportunidade_bp
    app.register_blueprint(custo_oportunidade_bp)

    from app.routes.titulo_cvs_routes import titulo_cvs_bp
    app.register_blueprint(titulo_cvs_bp)

    from app.routes.boletim_financeiro_routes import boletim_financeiro_bp
    app.register_blueprint(boletim_financeiro_bp)

    from app.routes.relatorio_gestao_routes import relatorio_gestao_bp
    app.register_blueprint(relatorio_gestao_bp)

    from app.routes.cotas_fundos_routes import cotas_fundos_bp
    app.register_blueprint(cotas_fundos_bp)

    from app.routes.indices_anbima_routes import indices_anbima_bp
    app.register_blueprint(indices_anbima_bp)

    from app.routes.bloqueios_judiciais_routes import bloqueios_judiciais_bp
    app.register_blueprint(bloqueios_judiciais_bp)

    from app.routes.composicao_fundos_routes import composicao_fundos_bp
    app.register_blueprint(composicao_fundos_bp)

    from app.routes.doc_catalogo_routes import catalogo_dados_bp
    app.register_blueprint(catalogo_dados_bp)

    from app.routes.presenca_routes import presenca_bp
    app.register_blueprint(presenca_bp)

    # Modelagem de Dados (admin e moderador)
    from app.routes.modelagem_dados_routes import modelagem_dados_bp
    app.register_blueprint(modelagem_dados_bp)

    # Tabelas de cada aplicativo (botão "Tabelas" dentro dos aplicativos)
    from app.routes.tabelas_aplicativo_routes import tabelas_aplicativo_bp
    app.register_blueprint(tabelas_aplicativo_bp)

    from app.routes.analise_financeira_pf_routes import analise_financeira_pf_bp
    app.register_blueprint(analise_financeira_pf_bp)

    # Contas Contábeis (vinculação FCO e balancete SISGEA x Balancete)
    from app.routes.contas_contabeis_routes import contas_contabeis_bp
    app.register_blueprint(contas_contabeis_bp)

    # Auditoria V2 (telas)
    from app.routes.auditoria_v2_routes import auditoria_v2_bp
    app.register_blueprint(auditoria_v2_bp)

    # Solicitações à Área (registro do que pedem à área, andamento e homologação)
    from app.routes.solicitacoes_routes import solicitacoes_bp
    app.register_blueprint(solicitacoes_bp)

    # Definir rota raiz para redirecionar para o portal GEINC
    @app.route('/')
    def index():
        from flask import redirect, url_for
        from flask_login import current_user

        if not current_user.is_authenticated:
            return redirect(url_for('auth.login'))

        return redirect(url_for('main.geinc_index'))

    @app.template_filter('mil')
    def mil(valor):
        """Formata inteiros com separador de milhar no padrão brasileiro (1.234.567)."""
        if valor is None or valor == '':
            return '0'
        try:
            return '{:,.0f}'.format(float(valor)).replace(',', '.')
        except (ValueError, TypeError):
            return valor

    @app.context_processor
    def inject_pendentes_reset():
        if current_user.is_authenticated and (current_user.perfil in ['admin', 'moderador']):
            from app.models.reset_senha import ResetSenha
            pendentes_count = ResetSenha.query.filter_by(STATUS='PENDENTE', DELETED_AT=None).count()
            return {'pendentes_count': pendentes_count}
        return {'pendentes_count': 0}


    # Auditoria V2: captura automática de todas as ações e alterações.
    # Fica por último para enxergar todos os blueprints registrados acima.
    from app.auditoria_v2 import iniciar_auditoria_v2
    iniciar_auditoria_v2(app)

    return app
