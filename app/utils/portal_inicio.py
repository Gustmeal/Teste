# -*- coding: utf-8 -*-
"""
Dados da página inicial do Portal GEINC (rota main.geinc_index).

Tudo o que a tela inicial mostra sai daqui (nada fixo no HTML):
- catálogo de aplicativos e categorias (os cards);
- permissão do usuário em cada aplicativo (card liberado ou bloqueado);
- selo "Novo", que expira sozinho com base na Auditoria V2;
- "Acessados recentemente" do usuário (Auditoria V2 - AUD_TB001_REQUISICAO);
- números do topo: aplicativos liberados, solicitações em aberto e usuários online.

Cada consulta ao banco é protegida: se alguma falhar, a página continua
abrindo e o número aparece como indisponível.

Compatível com Python 3.9 e 3.12.
"""

import time
import traceback
from collections import OrderedDict
from datetime import datetime

from flask import url_for
from sqlalchemy import text

from app import db


# =====================================================================
# CONFIGURAÇÕES
# =====================================================================

TB_REQUISICAO = 'BDG.AUD_TB001_REQUISICAO'
TB_PRESENCA = 'BDG.APK_TB012_PRESENCA_USUARIO'
TB_SOLICITACOES = 'BDG.SOL_TB001_SOLICITACOES'
TB_SOL_ENVOLVIDOS = 'BDG.SOL_TB002_ENVOLVIDOS'

DIAS_SELO_NOVO = 45          # Por quantos dias um aplicativo marcado como novo mostra o selo "Novo"
DIAS_RECENTES = 30           # Janela de "Acessados recentemente"
QTDE_RECENTES = 4            # Quantos aparecem na faixa de recentes
CACHE_PRIMEIRO_ACESSO_SEG = 600  # A data do 1º acesso de cada aplicativo é guardada em memória por 10 min

PERFIS_GESTORES = ('admin', 'moderador')
STATUS_SOLICITACAO_FINAIS = ('CONCLUIDA_HOMOLOGADA', 'CONCLUIDA_NAO_HOMOLOGADA', 'CANCELADA')

DIAS_SEMANA = ['segunda-feira', 'terça-feira', 'quarta-feira', 'quinta-feira',
               'sexta-feira', 'sábado', 'domingo']
MESES = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho',
         'agosto', 'setembro', 'outubro', 'novembro', 'dezembro']


# =====================================================================
# CATÁLOGO DE CATEGORIAS E APLICATIVOS
# ---------------------------------------------------------------------
# Para incluir um aplicativo novo na tela inicial basta acrescentar um
# item em APLICATIVOS. Campos:
#   endpoint  -> rota de entrada (o blueprint é tirado daqui)
#   sistema   -> chave em PermissaoSistema.SISTEMAS_DISPONIVEIS que controla
#                o acesso (None = aberto a todos, como era antes)
#   selo      -> 'novo' (mostra "Novo" por DIAS_SELO_NOVO dias, contados do
#                primeiro acesso registrado na Auditoria V2), 'ativo' ou 'dev'
#   gradiente -> classe de cor do ícone (gradient-xxx do CSS da página)
# =====================================================================

CATEGORIAS = OrderedDict([
    ('contabil', {
        'nome': 'Gestão Contábil', 'icone': 'fa-book', 'cor': '#667eea',
        'descricao': 'Códigos, contas e demonstrativos contábeis',
    }),
    ('financeira', {
        'nome': 'Gestão Financeira', 'icone': 'fa-coins', 'cor': '#f6a23e',
        'descricao': 'Depósitos, boletins, títulos e análises financeiras',
    }),
    ('contratos', {
        'nome': 'Gestão de Contratos', 'icone': 'fa-file-contract', 'cor': '#1cc88a',
        'descricao': 'Cobrança, imóveis, faturas e pendências de contratos',
    }),
    ('pendencias', {
        'nome': 'Pendências CAIXA', 'icone': 'fa-box', 'cor': '#e74a3b',
        'descricao': 'Conferência de valores cobrados, retidos e repassados',
    }),
    ('analise', {
        'nome': 'Análise e Controle', 'icone': 'fa-chart-line', 'cor': '#36b9cc',
        'descricao': 'Indicadores de desempenho e histórico de eventos',
    }),
    ('ferramentas', {
        'nome': 'Ferramentas', 'icone': 'fa-tools', 'cor': '#6f42c1',
        'descricao': 'Exportação, relatórios, demandas e rotinas da área',
    }),
])

APLICATIVOS = [
    # ---------------- Gestão Contábil ----------------
    {'chave': 'codigos_contabeis', 'categoria': 'contabil', 'endpoint': 'codigo_contabil.index',
     'sistema': 'codigos_contabeis', 'nome': 'Códigos Contábeis', 'icone': 'fa-calculator',
     'gradiente': 'gradient-purple', 'selo': 'ativo',
     'descricao': 'Gerenciamento de códigos contábeis do PDG', 'palavras': 'pdg'},
    {'chave': 'fco', 'categoria': 'contabil', 'endpoint': 'contas_contabeis.index',
     'sistema': 'contas_contabeis', 'nome': 'FCO', 'icone': 'fa-balance-scale',
     'gradiente': 'gradient-teal', 'selo': 'novo',
     'descricao': 'Vinculação de contas ao FCO e conciliação SISGEA x Balancete',
     'palavras': 'contas contábeis sisgea balancete'},
    {'chave': 'demonstrativo_sucor', 'categoria': 'contabil', 'endpoint': 'demonstrativo_sucor.index',
     'sistema': None, 'nome': 'Demonstrativos SUCOR', 'icone': 'fa-chart-bar',
     'gradiente': 'gradient-blue', 'selo': 'ativo',
     'descricao': 'Comparação de demonstrativos entre períodos', 'palavras': 'sucor'},

    # ---------------- Gestão Financeira ----------------
    {'chave': 'depositos_judiciais', 'categoria': 'financeira', 'endpoint': 'depositos_judiciais.index',
     'sistema': None, 'nome': 'Depósitos Judiciais', 'icone': 'fa-gavel',
     'gradiente': 'gradient-orange', 'selo': 'ativo',
     'descricao': 'Gestão de depósitos judiciais SUFIN', 'palavras': 'sufin'},
    {'chave': 'boletim_financeiro', 'categoria': 'financeira', 'endpoint': 'boletim_financeiro.index',
     'sistema': None, 'nome': 'Boletim Financeiro', 'icone': 'fa-file-invoice-dollar',
     'gradiente': 'gradient-green', 'selo': 'novo',
     'descricao': 'Importação e controle do Boletim Financeiro mensal', 'palavras': 'caixa execução natureza'},
    {'chave': 'custo_oportunidade', 'categoria': 'financeira', 'endpoint': 'custo_oportunidade.index',
     'sistema': 'custo_oportunidade', 'nome': 'Custo de Oportunidade', 'icone': 'fa-chart-area',
     'gradiente': 'gradient-cyan', 'selo': 'novo',
     'descricao': 'Importação automática de dados DI Futuro da B3', 'palavras': 'b3 di futuro selic'},
    {'chave': 'titulo_cvs', 'categoria': 'financeira', 'endpoint': 'titulo_cvs.index',
     'sistema': 'titulo_cvs', 'nome': 'Título CVS', 'icone': 'fa-file-invoice',
     'gradiente': 'gradient-orange', 'selo': 'novo',
     'descricao': 'Resumo de Títulos CVS por contrato e data', 'palavras': 'resumo contrato estoque'},
    {'chave': 'analise_financeira_pf', 'categoria': 'financeira', 'endpoint': 'analise_financeira_pf.index',
     'sistema': 'analise_financeira_pf', 'nome': 'Análise Financeira PF', 'icone': 'fa-home',
     'gradiente': 'gradient-blue', 'selo': 'novo',
     'descricao': 'VPL da execução extrajudicial de contratos PF', 'palavras': 'vpl execução extrajudicial'},

    # ---------------- Gestão de Contratos ----------------
    {'chave': 'credenciamento', 'categoria': 'contratos', 'endpoint': 'credenciamento.index',
     'sistema': 'credenciamento', 'nome': 'Assessoria de Cobranças', 'icone': 'fa-handshake',
     'gradiente': 'gradient-green', 'selo': 'ativo',
     'descricao': 'Credenciamento e avaliação de empresas', 'palavras': 'credenciamento dca distribuição'},
    {'chave': 'sumov', 'categoria': 'contratos', 'endpoint': 'sumov.index',
     'sistema': 'sumov', 'nome': 'SUMOV', 'icone': 'fa-building',
     'gradiente': 'gradient-pink', 'selo': 'ativo',
     'descricao': 'Gestão de contratos e imóveis', 'palavras': 'imóveis ans despesas laudos vencimento'},
    {'chave': 'fatura_caixa', 'categoria': 'contratos', 'endpoint': 'fatura_caixa.index',
     'sistema': None, 'nome': 'Fatura Caixa', 'icone': 'fa-file-invoice-dollar',
     'gradiente': 'gradient-cyan', 'selo': 'novo',
     'descricao': 'Gestão de faturas da Caixa Seguradora', 'palavras': 'seguradora'},
    {'chave': 'caixa_emgea', 'categoria': 'contratos', 'endpoint': 'caixa_emgea.index',
     'sistema': 'sumov', 'nome': 'Inclusão de Pendências', 'icone': 'fa-building',
     'gradiente': 'gradient-pink', 'selo': 'ativo',
     'descricao': 'Gerenciamento de caixas EMGEA com pendências e retenções', 'palavras': 'caixa emgea retenções'},

    # ---------------- Pendências CAIXA ----------------
    {'chave': 'pendencia_retencao', 'categoria': 'pendencias', 'endpoint': 'pendencia_retencao.index',
     'sistema': None, 'nome': 'Cobrados vs Retidos', 'icone': 'fa-balance-scale',
     'gradiente': 'gradient-red', 'selo': 'ativo',
     'descricao': 'Comparação de pendências e valores retidos', 'palavras': 'pendências'},
    {'chave': 'cobrado_repassado', 'categoria': 'pendencias', 'endpoint': 'cobrado_repassado.index',
     'sistema': None, 'nome': 'Cobrado vs Repassado', 'icone': 'fa-exchange-alt',
     'gradiente': 'gradient-yellow', 'selo': 'ativo',
     'descricao': 'Análise de valores cobrados e repassados', 'palavras': 'pendências'},

    # ---------------- Análise e Controle ----------------
    {'chave': 'indicadores', 'categoria': 'analise', 'endpoint': 'indicador.index',
     'sistema': 'indicadores', 'nome': 'Indicadores', 'icone': 'fa-tachometer-alt',
     'gradiente': 'gradient-teal', 'selo': 'ativo',
     'descricao': 'Gestão de indicadores de desempenho', 'palavras': 'metas'},
    {'chave': 'linha_tempo', 'categoria': 'analise', 'endpoint': 'linha_tempo.index',
     'sistema': None, 'nome': 'Linha do Tempo (GECRE)', 'icone': 'fa-timeline',
     'gradiente': 'gradient-purple', 'selo': 'ativo',
     'descricao': 'Gerenciamento de eventos históricos', 'palavras': 'gecre eventos'},

    # ---------------- Ferramentas ----------------
    {'chave': 'export', 'categoria': 'ferramentas', 'endpoint': 'export.index',
     'sistema': None, 'nome': 'Exportação de Dados', 'icone': 'fa-download',
     'gradiente': 'gradient-indigo', 'selo': 'ativo',
     'descricao': 'Exporte dados para Excel, PDF ou Word', 'palavras': 'excel pdf word'},
    {'chave': 'relatorio', 'categoria': 'ferramentas', 'endpoint': 'relatorio.index',
     'sistema': None, 'nome': 'Gerador de Relatórios', 'icone': 'fa-file-invoice',
     'gradiente': 'gradient-teal', 'selo': 'dev',
     'descricao': 'Crie relatórios personalizados com dados em tempo real', 'palavras': 'relatórios'},
    {'chave': 'demandas', 'categoria': 'ferramentas', 'endpoint': 'demandas.index',
     'sistema': None, 'nome': 'Demandas de Trabalho', 'icone': 'fa-tasks',
     'gradiente': 'gradient-purple', 'selo': 'ativo',
     'descricao': 'Gerencie demandas e controle prazos de trabalho', 'palavras': 'prazos'},
    {'chave': 'solicitacoes', 'categoria': 'ferramentas', 'endpoint': 'solicitacoes.index',
     'sistema': 'solicitacoes_area', 'nome': 'Solicitações à Área', 'icone': 'fa-clipboard-check',
     'gradiente': 'gradient-teal', 'selo': 'novo',
     'descricao': 'Registro do que é pedido à área, andamento, entrega e homologação',
     'palavras': 'pedidos demandas homologação termo aplicativo painel'},
    {'chave': 'teletrabalho', 'categoria': 'ferramentas', 'endpoint': 'teletrabalho.index',
     'sistema': None, 'nome': 'Calendário de Teletrabalho', 'icone': 'fa-home-lg-alt',
     'gradiente': 'gradient-indigo', 'selo': 'ativo',
     'descricao': 'Gerencie seus dias de trabalho remoto com limite de 30% por área',
     'palavras': 'trabalho remoto calendário'},
]


# Cache em memória: {blueprint: dias desde o 1º acesso} + dias de histórico da auditoria
_cache_primeiro_acesso = {'quando': 0.0, 'por_blueprint': None, 'dias_historico': None}


# =====================================================================
# AUXILIARES
# =====================================================================

def _blueprint(endpoint):
    return endpoint.split('.', 1)[0] if '.' in endpoint else endpoint


def _eh_gestor(usuario):
    return getattr(usuario, 'perfil', None) in PERFIS_GESTORES


def _saudacao(agora):
    if agora.hour < 12:
        return 'Bom dia'
    if agora.hour < 18:
        return 'Boa tarde'
    return 'Boa noite'


def _data_por_extenso(agora):
    return '{}, {} de {} de {}'.format(
        DIAS_SEMANA[agora.weekday()], agora.day, MESES[agora.month - 1], agora.year)


def _primeiro_nome(usuario):
    nome = (getattr(usuario, 'nome', None) or '').strip()
    return nome.split()[0].capitalize() if nome else ''


def _tempo_desde(minutos):
    """Texto curto do tipo 'há 5 min', 'há 3 h', 'ontem', 'há 4 dias'."""
    if minutos is None:
        return ''
    minutos = max(0, int(minutos))
    if minutos < 1:
        return 'agora há pouco'
    if minutos < 60:
        return 'há {} min'.format(minutos)
    horas = minutos // 60
    if horas < 24:
        return 'há {} h'.format(horas)
    dias = horas // 24
    if dias == 1:
        return 'ontem'
    return 'há {} dias'.format(dias)


# =====================================================================
# CONSULTAS
# =====================================================================

def _permissoes_usuario(usuario):
    """
    Retorna {sistema: True/False} com a mesma regra do decorador sistema_requerido
    (PermissaoSistema.verificar_acesso): admin/moderador acessam tudo; para os
    demais vale o registro em PermissaoSistema e, se não houver registro, o acesso
    é liberado. Aqui é só leitura (uma única consulta), sem gravar nada.
    """
    if _eh_gestor(usuario):
        return None  # None = acesso a tudo
    try:
        from app.models.permissao_sistema import PermissaoSistema
        linhas = PermissaoSistema.query.filter_by(USUARIO_ID=usuario.id, DELETED_AT=None).all()
        return dict((p.SISTEMA, bool(p.TEM_ACESSO)) for p in linhas)
    except Exception:
        db.session.rollback()
        traceback.print_exc()
        return {}


def _dias_desde_primeiro_acesso():
    """
    Dias desde o primeiro acesso de cada blueprint na Auditoria V2 e há quantos
    dias a auditoria tem histórico. Fica em cache por CACHE_PRIMEIRO_ACESSO_SEG.
    """
    agora = time.time()
    cache = _cache_primeiro_acesso
    if cache['por_blueprint'] is not None and agora - cache['quando'] < CACHE_PRIMEIRO_ACESSO_SEG:
        return cache['por_blueprint'], cache['dias_historico']

    por_blueprint = {}
    dias_historico = 0
    try:
        linhas = db.session.execute(text("""
            SELECT BLUEPRINT,
                   DATEDIFF(DAY, MIN(DT_INICIO), GETDATE()) AS DIAS
              FROM """ + TB_REQUISICAO + """
             WHERE BLUEPRINT IS NOT NULL
             GROUP BY BLUEPRINT
        """)).fetchall()
        for linha in linhas:
            dias = int(linha.DIAS or 0)
            por_blueprint[linha.BLUEPRINT] = dias
            dias_historico = max(dias_historico, dias)
    except Exception:
        db.session.rollback()
        traceback.print_exc()
        return {}, 0

    cache['quando'] = agora
    cache['por_blueprint'] = por_blueprint
    cache['dias_historico'] = dias_historico
    return por_blueprint, dias_historico


def _recentes_usuario(usuario_id):
    """Aplicativos que o usuário abriu nos últimos DIAS_RECENTES dias (mais recente primeiro)."""
    try:
        return db.session.execute(text("""
            SELECT TOP 40 BLUEPRINT,
                   COUNT(*) AS QTDE,
                   DATEDIFF(MINUTE, MAX(DT_INICIO), GETDATE()) AS MINUTOS
              FROM """ + TB_REQUISICAO + """
             WHERE USUARIO_ID = :uid
               AND DT_INICIO >= DATEADD(DAY, :dias_neg, GETDATE())
               AND TIPO_ACAO = 'ACESSO'
               AND BLUEPRINT IS NOT NULL
             GROUP BY BLUEPRINT
             ORDER BY MAX(DT_INICIO) DESC
        """), {'uid': usuario_id, 'dias_neg': -DIAS_RECENTES}).fetchall()
    except Exception:
        db.session.rollback()
        traceback.print_exc()
        return []


def _solicitacoes_abertas(usuario):
    """
    Solicitações à Área em aberto. Gestor vê o total da área; os demais veem só
    as que pediram, criaram ou em que estão envolvidos (mesma regra da lista do módulo).
    """
    try:
        sql = """
            SELECT COUNT(*)
              FROM """ + TB_SOLICITACOES + """ S
             WHERE S.DELETED_AT IS NULL
               AND S.STATUS NOT IN ('CONCLUIDA_HOMOLOGADA', 'CONCLUIDA_NAO_HOMOLOGADA', 'CANCELADA')
        """
        params = {}
        if not _eh_gestor(usuario):
            sql += """
               AND (S.ID_USUARIO_SOLICITANTE = :uid OR S.ID_USUARIO_CRIACAO = :uid OR EXISTS (
                    SELECT 1 FROM """ + TB_SOL_ENVOLVIDOS + """ EV
                     WHERE EV.ID_SOLICITACAO = S.ID_SOLICITACAO
                       AND EV.ID_USUARIO = :uid AND EV.DELETED_AT IS NULL))
            """
            params['uid'] = usuario.id
        return int(db.session.execute(text(sql), params).scalar() or 0)
    except Exception:
        db.session.rollback()
        traceback.print_exc()
        return None


def _usuarios_online():
    """Usuários distintos com o portal aberto agora (mesmo limite de sinal do painel de presença)."""
    try:
        from app.utils.presenca import LIMITE_OFFLINE_SEG
        return int(db.session.execute(text("""
            SELECT COUNT(DISTINCT USUARIO_ID)
              FROM """ + TB_PRESENCA + """
             WHERE FECHADA = 0
               AND DT_ULTIMO_SINAL >= DATEADD(SECOND, :seg_neg, GETDATE())
        """), {'seg_neg': -LIMITE_OFFLINE_SEG}).scalar() or 0)
    except Exception:
        db.session.rollback()
        traceback.print_exc()
        return None


# =====================================================================
# MONTAGEM DA PÁGINA
# =====================================================================

def _url_segura(endpoint):
    try:
        return url_for(endpoint)
    except Exception:
        return None


def _selo(app, dias_por_blueprint, dias_historico):
    """
    'dev'   -> Em desenvolvimento
    'novo'  -> mostra "Novo" enquanto o 1º acesso registrado tiver menos de DIAS_SELO_NOVO dias.
               Se a auditoria ainda não tem histórico suficiente para julgar, mantém "Novo".
    demais  -> Ativo
    """
    if app['selo'] == 'dev':
        return {'tipo': 'dev', 'rotulo': 'Em desenvolvimento'}
    if app['selo'] == 'novo':
        dias = dias_por_blueprint.get(_blueprint(app['endpoint']))
        historico_suficiente = dias_historico >= DIAS_SELO_NOVO
        if dias is None or not historico_suficiente or dias < DIAS_SELO_NOVO:
            return {'tipo': 'novo', 'rotulo': 'Novo'}
    return {'tipo': 'ativo', 'rotulo': 'Ativo'}


def montar_pagina_inicial(usuario):
    agora = datetime.now()
    gestor = _eh_gestor(usuario)

    permissoes = _permissoes_usuario(usuario)
    dias_por_blueprint, dias_historico = _dias_desde_primeiro_acesso()

    # ---------- cards por categoria ----------
    categorias = OrderedDict()
    for chave, cat in CATEGORIAS.items():
        categorias[chave] = dict(cat, chave=chave, aplicativos=[])

    por_blueprint = {}
    total_liberados = 0
    total_novos = 0

    for app in APLICATIVOS:
        url = _url_segura(app['endpoint'])
        if not url or app['categoria'] not in categorias:
            continue

        if permissoes is None or not app['sistema']:
            liberado = True
        else:
            liberado = permissoes.get(app['sistema'], True)

        selo = _selo(app, dias_por_blueprint, dias_historico)
        categoria = categorias[app['categoria']]
        item = {
            'chave': app['chave'],
            'nome': app['nome'],
            'descricao': app['descricao'],
            'icone': app['icone'],
            'gradiente': app['gradiente'],
            'url': url,
            'liberado': liberado,
            'selo': selo,
            'categoria': categoria['chave'],
            'categoria_nome': categoria['nome'],
            'busca': ' '.join([app['nome'], app['descricao'], app.get('palavras', ''),
                               categoria['nome']]).lower(),
        }
        categoria['aplicativos'].append(item)
        por_blueprint[_blueprint(app['endpoint'])] = item
        if liberado:
            total_liberados += 1
        if selo['tipo'] == 'novo':
            total_novos += 1

    categorias = [c for c in categorias.values() if c['aplicativos']]
    total_aplicativos = sum(len(c['aplicativos']) for c in categorias)

    # ---------- acessados recentemente ----------
    recentes = []
    for linha in _recentes_usuario(usuario.id):
        item = por_blueprint.get(linha.BLUEPRINT)
        if not item or not item['liberado']:
            continue
        recentes.append({
            'nome': item['nome'],
            'icone': item['icone'],
            'gradiente': item['gradiente'],
            'url': item['url'],
            'categoria_nome': item['categoria_nome'],
            'quando': _tempo_desde(linha.MINUTOS),
            'acessos': int(linha.QTDE or 0),
        })
        if len(recentes) >= QTDE_RECENTES:
            break

    # ---------- números do topo ----------
    indicadores = [{
        'icone': 'fa-th-large',
        'valor': total_liberados,
        'complemento': 'de {}'.format(total_aplicativos) if total_liberados != total_aplicativos else '',
        'rotulo': 'Aplicativos liberados para você',
        'url': None,
    }]

    abertas = _solicitacoes_abertas(usuario)
    indicadores.append({
        'icone': 'fa-clipboard-list',
        'valor': abertas,
        'complemento': '',
        'rotulo': 'Solicitações em aberto' if gestor else 'Suas solicitações em aberto',
        'url': _url_segura('solicitacoes.index') and url_for('solicitacoes.index', situacao='abertas'),
    })

    if gestor:
        indicadores.append({
            'icone': 'fa-signal',
            'valor': _usuarios_online(),
            'complemento': '',
            'rotulo': 'Usuários online agora',
            'url': _url_segura('presenca.painel'),
        })

    indicadores.append({
        'icone': 'fa-star',
        'valor': total_novos,
        'complemento': '',
        'rotulo': 'Aplicativos novos' if total_novos != 1 else 'Aplicativo novo',
        'url': None,
        'filtro': 'novos' if total_novos else None,
    })

    return {
        'saudacao': _saudacao(agora),
        'primeiro_nome': _primeiro_nome(usuario),
        'data_extenso': _data_por_extenso(agora),
        'indicadores': indicadores,
        'recentes': recentes,
        'dias_recentes': DIAS_RECENTES,
        'categorias': categorias,
        'total_aplicativos': total_aplicativos,
        'total_novos': total_novos,
    }
