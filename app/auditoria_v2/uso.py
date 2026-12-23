# -*- coding: utf-8 -*-
"""
app/auditoria_v2/uso.py
Uso dos aplicativos: quais são os mais e os menos usados, quem usa, em qual
subaplicativo, por quanto tempo e em que horários.

Fonte dos dados (nada fixo no front-end):
    BDG.AUD_TB001_REQUISICAO  -> cada ação do usuário (quem, quando, em qual rota)
    BDG.AUD_TB006_APLICATIVO  -> nome de cada parte (blueprint), editável na tela
    BDG.AUD_TB007_CONFIG      -> pausa máxima e tempo da última ação
    portal_inicio.APLICATIVOS -> catálogo dos aplicativos (inclusive os sem nenhum uso)
    tabelas_aplicativo        -> subaplicativos da SUMOV (nome, ícone e endereços)

Como o tempo é calculado:
    Para cada pessoa, o tempo de uma ação é o intervalo até a PRÓXIMA ação dela no
    portal. Se o intervalo passar de USO_PAUSA_MAX_MIN, a pessoa parou: a ação conta
    só USO_ULTIMA_ACAO_MIN. É uma linha do tempo única por pessoa, então duas abas
    abertas ao mesmo tempo não contam em dobro.

Otimização: uma consulta agregada por período (cache de 5 minutos); os filtros de
área, pessoa, aplicativo e subaplicativo são aplicados em memória.

Compatível com Python 3.9 e 3.12.
"""

import threading
import time
from collections import OrderedDict, namedtuple
from datetime import date, datetime, timedelta

from flask import current_app
from sqlalchemy import bindparam, text

from app import db
from app.auditoria_v2 import config as aud_config
from app.auditoria_v2.impacto import SEM_AREA, TIPOS_UTEIS

TABELA = 'BDG.AUD_TB001_REQUISICAO'

# Aplicativos formados por mais de um blueprint (o principal vem primeiro)
PARTES = {
    'codigos_contabeis': ('codigo_contabil', 'vinculacao', 'vinculacao_dre', 'demonstrativo'),
    'credenciamento': ('credenciamento', 'edital', 'periodo', 'empresa', 'criterio', 'limite', 'meta'),
    'boletim_financeiro': ('boletim_financeiro', 'relatorio_gestao', 'cotas_fundos', 'composicao_fundos',
                           'bloqueios_judiciais', 'indices_anbima'),
    'sumov': ('sumov', 'siscalculo'),
}
# Aplicativo que fica só no menu lateral, fora do catálogo da tela inicial
EXTRAS = [{'chave': 'converter', 'endpoint': 'converter.index', 'nome': 'Conversor de Documentos',
           'icone': 'fa-sync-alt', 'categoria': 'ferramentas'}]
# Telas da SUMOV que não têm página de documentação própria
SUMOV_OUTRAS = [
    ('sumov_faturamento', 'Faturamento (tela inicial)', 'fa-file-invoice-dollar', ('/sumov/faturamento',)),
    ('sumov_evidencias', 'Evidências', 'fa-folder-open', ('/sumov/evidencias',)),
    ('sumov_relacao', 'Relação Imóvel/Contrato', 'fa-link', ('/sumov/relacao-imovel-contrato',)),
    ('sumov_menu', 'Menu da SUMOV', 'fa-th-large', ('/sumov',)),
]

DIAS_NOMES = ['segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado', 'domingo']
DIAS_SEMANA = ['Seg', 'Ter', 'Qua', 'Qui', 'Sex', 'Sáb', 'Dom']
MAX_DIAS_DIARIO = 62        # acima disso a evolução é mostrada por semana
_TTL_CACHE = 300
_MAX_CACHE = 12

_lock = threading.Lock()
_cache = OrderedDict()

Linha = namedtuple('Linha', 'uid app parte rota dia hora acoes gravacoes exportacoes erros seg ultima')


# ======================================================================
# Catálogo de aplicativos e subaplicativos
# ======================================================================
def catalogo():
    """OrderedDict {chave: {chave, nome, icone, categoria, blueprints}} de todos os aplicativos."""
    from app.utils.portal_inicio import APLICATIVOS, CATEGORIAS

    apps = OrderedDict()
    for a in list(APLICATIVOS) + EXTRAS:
        principal = a['endpoint'].split('.', 1)[0]
        apps[a['chave']] = {
            'chave': a['chave'], 'nome': a['nome'], 'icone': a['icone'],
            'categoria': (CATEGORIAS.get(a['categoria']) or {}).get('nome', ''),
            'blueprints': PARTES.get(a['chave'], (principal,)),
        }
    return apps


def _partes_sumov():
    from app.tabelas_aplicativo import APLICATIVOS_DOCUMENTADOS, obter_documentacao

    partes = []
    for chave in APLICATIVOS_DOCUMENTADOS:
        if not chave.startswith('sumov_'):
            continue
        doc = obter_documentacao(chave)
        enderecos = []
        for lista in (doc.get('rotas') or {}).values():
            enderecos.extend('/sumov' + e for e in lista)
        if not enderecos:
            enderecos = ['/sumov/siscalculo']
        partes.append((chave, doc['nome'], doc['icone'], tuple(enderecos)))
    return partes + SUMOV_OUTRAS


def partes_do_aplicativo(app_info):
    """Lista [(chave, nome, icone)] dos subaplicativos; vazia quando o aplicativo é um só."""
    if app_info['chave'] == 'sumov':
        return [(c, n, i) for c, n, i, _e in _partes_sumov()]
    if len(app_info['blueprints']) < 2:
        return []
    partes = []
    for bp in app_info['blueprints']:
        if bp == app_info['blueprints'][0]:
            partes.append((bp, 'Telas principais', app_info['icone']))
        else:
            partes.append((bp, aud_config.aplicativo(bp)['nome'], 'fa-puzzle-piece'))
    return partes


def _enderecos_das_rotas():
    return dict((r.endpoint, r.rule) for r in current_app.url_map.iter_rules())


def _classificador():
    """Função (blueprint, rota) -> (aplicativo, parte). Aplicativo None = área geral do portal."""
    do_blueprint = {}
    for chave, a in catalogo().items():
        for bp in a['blueprints']:
            do_blueprint[bp] = chave
    enderecos = _enderecos_das_rotas()
    # Do endereço mais longo para o mais curto: vale sempre o mais específico
    prefixos = sorted(((e, c) for c, _n, _i, es in _partes_sumov() for e in es), key=lambda x: -len(x[0]))
    memoria = {}

    def _parte_sumov(rota):
        endereco = enderecos.get(rota) or ''
        for prefixo, chave in prefixos:
            if endereco == prefixo or endereco.startswith(prefixo + '/'):
                return chave
        return 'sumov_menu'

    def classificar(bp, rota):
        par = (bp, rota)
        if par not in memoria:
            app = do_blueprint.get(bp)
            memoria[par] = (app, _parte_sumov(rota) if app == 'sumov' else bp)
        return memoria[par]
    return classificar


def nome_da_tela(rota):
    """Primeira linha da descrição da função no código; sem ela, o nome da rota."""
    funcao = current_app.view_functions.get(rota)
    descricao = ((getattr(funcao, '__doc__', None) or '').strip().split('\n')[0]).strip().rstrip('.')
    if descricao:
        return descricao if len(descricao) <= 90 else descricao[:87] + '...'
    return (rota or '').split('.')[-1].replace('_', ' ').capitalize()


# ======================================================================
# Consulta (uma por período, com cache)
# ======================================================================
def parametros_tempo():
    """(pausa máxima, tempo da última ação), em minutos."""
    pausa = max(1, aud_config.obter_int('USO_PAUSA_MAX_MIN', 15))
    return pausa, max(0, min(aud_config.obter_int('USO_ULTIMA_ACAO_MIN', 1), pausa))


def _inicio_dia(d):
    return datetime.combine(d, datetime.min.time())


def _data(valor):
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    return datetime.strptime(str(valor)[:10], '%Y-%m-%d').date()


def _data_hora(valor):
    if valor is None or isinstance(valor, datetime):
        return valor
    return datetime.strptime(str(valor)[:19], '%Y-%m-%d %H:%M:%S')


def _consultar(ini, fim, pausa, final, automaticos):
    if db.engine.dialect.name == 'mssql':
        dia, hora = 'CONVERT(DATE, DT_INICIO)', 'DATEPART(HOUR, DT_INICIO)'
        intervalo = 'DATEDIFF(SECOND, DT_INICIO, PROXIMA)'
    else:
        dia, hora = 'DATE(DT_INICIO)', "CAST(STRFTIME('%H', DT_INICIO) AS INTEGER)"
        intervalo = 'CAST(ROUND((JULIANDAY(PROXIMA) - JULIANDAY(DT_INICIO)) * 86400) AS INTEGER)'

    params = {'ini': _inicio_dia(ini), 'fim': _inicio_dia(fim + timedelta(days=1)),
              'pausa': pausa * 60, 'final': final * 60, 'uteis': list(TIPOS_UTEIS)}
    expansiveis = [bindparam('uteis', expanding=True)]
    # Chamadas que a própria página faz sozinha (avisos, chat) não são ação da pessoa
    sem_automaticas = ''
    if automaticos:
        sem_automaticas = ' AND (COALESCE(AJAX, 0) = 0 OR BLUEPRINT IS NULL OR BLUEPRINT NOT IN :automaticos)'
        params['automaticos'] = list(automaticos)
        expansiveis.append(bindparam('automaticos', expanding=True))

    sql = text("""
        SELECT USUARIO_ID, BLUEPRINT, ROTA, {dia} AS DIA, {hora} AS HORA,
               SUM(CASE WHEN TIPO_ACAO IN :uteis THEN 1 ELSE 0 END)       AS ACOES,
               SUM(CASE WHEN TIPO_ACAO = 'ALTERACAO' THEN 1 ELSE 0 END)   AS GRAVACOES,
               SUM(CASE WHEN TIPO_ACAO = 'EXPORTACAO' THEN 1 ELSE 0 END)  AS EXPORTACOES,
               SUM(CASE WHEN TIPO_ACAO = 'ERRO' THEN 1 ELSE 0 END)        AS ERROS,
               SUM(CASE WHEN PROXIMA IS NULL OR {intervalo} > :pausa THEN :final ELSE {intervalo} END) AS SEGUNDOS,
               MAX(DT_INICIO) AS ULTIMA
          FROM (SELECT USUARIO_ID, BLUEPRINT, ROTA, TIPO_ACAO, DT_INICIO,
                       LEAD(DT_INICIO) OVER (PARTITION BY USUARIO_ID ORDER BY DT_INICIO, ID) AS PROXIMA
                  FROM {tabela}
                 WHERE DT_INICIO >= :ini AND DT_INICIO < :fim AND USUARIO_ID IS NOT NULL{filtro}) T
         GROUP BY USUARIO_ID, BLUEPRINT, ROTA, {dia}, {hora}
    """.format(dia=dia, hora=hora, intervalo=intervalo, tabela=TABELA, filtro=sem_automaticas)) \
        .bindparams(*expansiveis)

    classificar = _classificador()
    linhas = []
    for r in db.session.execute(sql, params):
        acoes, erros = int(r.ACOES or 0), int(r.ERROS or 0)
        if not acoes and not erros:
            continue        # login, logout e acesso negado não são uso de aplicativo
        app, parte = classificar(r.BLUEPRINT, r.ROTA)
        linhas.append(Linha(int(r.USUARIO_ID), app, parte, r.ROTA, _data(r.DIA), int(r.HORA), acoes,
                            int(r.GRAVACOES or 0), int(r.EXPORTACOES or 0), erros,
                            max(0, int(r.SEGUNDOS or 0)), _data_hora(r.ULTIMA)))

    # Nome e área de cada pessoa como estavam na ação mais recente do período
    pessoas = {}
    for r in db.session.execute(text("""
        SELECT USUARIO_ID, USUARIO_NOME, USUARIO_AREA
          FROM (SELECT USUARIO_ID, USUARIO_NOME, USUARIO_AREA,
                       ROW_NUMBER() OVER (PARTITION BY USUARIO_ID ORDER BY DT_INICIO DESC, ID DESC) AS RN
                  FROM {} WHERE DT_INICIO >= :ini AND DT_INICIO < :fim AND USUARIO_ID IS NOT NULL) T
         WHERE RN = 1""".format(TABELA)), {'ini': params['ini'], 'fim': params['fim']}):
        pessoas[int(r.USUARIO_ID)] = {'nome': r.USUARIO_NOME or 'Usuário {}'.format(r.USUARIO_ID),
                                      'area': (r.USUARIO_AREA or '').strip().upper() or SEM_AREA}
    return {'linhas': linhas, 'pessoas': pessoas}


def obter_dados(ini, fim):
    pausa, final = parametros_tempo()
    automaticos = tuple(sorted(aud_config.obter_lista('IMPACTO_IGNORAR_APPS')))
    chave = (ini, fim, pausa, final, automaticos)
    agora = time.time()
    with _lock:
        item = _cache.get(chave)
        if item and agora - item['quando'] < _TTL_CACHE:
            return item
    dados = _consultar(ini, fim, pausa, final, automaticos)
    dados['quando'] = agora
    with _lock:
        _cache[chave] = dados
        while len(_cache) > _MAX_CACHE:
            _cache.popitem(last=False)
    return dados


def invalidar_cache():
    with _lock:
        _cache.clear()


def _inicio_historico():
    valor = db.session.execute(text('SELECT MIN(DT_INICIO) FROM ' + TABELA)).scalar()
    return _data(valor) if valor is not None else None


# ======================================================================
# Somas
# ======================================================================
class Soma(object):
    """Acumula as medidas de um grupo de linhas."""

    def __init__(self):
        self.seg = self.acoes = self.gravacoes = self.exportacoes = self.erros = 0
        self.pessoas = set()
        self.usos = set()       # (pessoa, dia)
        self.dias = set()
        self.ultima = None

    def somar(self, r):
        self.seg += r.seg
        self.acoes += r.acoes
        self.gravacoes += r.gravacoes
        self.exportacoes += r.exportacoes
        self.erros += r.erros
        self.pessoas.add(r.uid)
        self.usos.add((r.uid, r.dia))
        self.dias.add(r.dia)
        if r.ultima and (self.ultima is None or r.ultima > self.ultima):
            self.ultima = r.ultima

    def dados(self):
        media = self.seg / len(self.usos) if self.usos else 0
        return {'seg': self.seg, 'tempo': formatar_tempo(self.seg), 'media_seg': int(media),
                'media': formatar_tempo(media), 'acoes': self.acoes, 'gravacoes': self.gravacoes,
                'exportacoes': self.exportacoes, 'erros': self.erros, 'pessoas': len(self.pessoas),
                'dias': len(self.dias), 'usos': len(self.usos), 'ultima': self.ultima,
                'ultima_ordem': self.ultima.strftime('%Y%m%d%H%M%S') if self.ultima else ''}


def _agrupar(linhas, chave):
    grupos = {}
    for r in linhas:
        k = chave(r)
        if k not in grupos:
            grupos[k] = Soma()
        grupos[k].somar(r)
    return grupos


def _somar(linhas):
    s = Soma()
    for r in linhas:
        s.somar(r)
    return s


def formatar_tempo(segundos):
    segundos = int(segundos or 0)
    if segundos <= 0:
        return '-'
    minutos = int(round(segundos / 60.0))
    if minutos < 1:
        return '< 1 min'
    if minutos < 60:
        return '{} min'.format(minutos)
    horas = '{:,}'.format(minutos // 60).replace(',', '.')
    return '{}h {:02d}min'.format(horas, minutos % 60)


def _pct(parte, total):
    return round(parte * 100.0 / total, 1) if total else 0


def _variacao(atual, anterior):
    """Variação em relação ao período anterior: {'pct', 'sentido'} ou None quando não dá para comparar."""
    if anterior is None or (not anterior and not atual):
        return None
    if not anterior:
        return {'pct': None, 'sentido': 'novo'}
    pct = int(round((atual - anterior) * 100.0 / anterior))
    return {'pct': pct, 'sentido': 'sobe' if pct > 0 else 'desce' if pct < 0 else 'igual'}


def _evolucao(linhas, ini, fim):
    """Tempo, pessoas e ações por dia (ou por semana, em períodos longos)."""
    semanal = (fim - ini).days + 1 > MAX_DIAS_DIARIO

    def _balde(d):
        return max(ini, d - timedelta(days=d.weekday())) if semanal else d
    grupos = _agrupar(linhas, lambda r: _balde(r.dia))
    serie, d = [], ini
    while d <= fim:
        s = grupos.get(d)
        ate = min(fim, d - timedelta(days=d.weekday()) + timedelta(days=6)) if semanal else d
        rotulo = d.strftime('%d/%m')
        titulo = '{} a {}'.format(rotulo, ate.strftime('%d/%m')) if semanal else \
            '{}, {}'.format(DIAS_SEMANA[d.weekday()], d.strftime('%d/%m/%Y'))
        serie.append({'rotulo': rotulo, 'titulo': titulo, 'seg': s.seg if s else 0,
                      'tempo': formatar_tempo(s.seg if s else 0), 'pessoas': len(s.pessoas) if s else 0,
                      'acoes': s.acoes if s else 0})
        d = ate + timedelta(days=1)
    maior = max([p['seg'] for p in serie] or [0])
    passo = max(1, (len(serie) + 11) // 12)
    for i, p in enumerate(serie):
        p['pct'] = _pct(p['seg'], maior)
        p['mostrar'] = i % passo == 0
    return {'semanal': semanal, 'pontos': serie, 'maior': formatar_tempo(maior)}


def _horarios(linhas):
    """Mapa dia da semana x hora e a faixa de horário mais comum."""
    if not linhas:
        return None
    grupos = _agrupar(linhas, lambda r: (r.dia.weekday(), r.hora))
    horas = [h for _d, h in grupos]
    dias = [d for d, _h in grupos]
    faixa = list(range(min(horas + [8]), max(horas + [17]) + 1))
    maior = max(s.seg for s in grupos.values()) or 1
    linhas_mapa = []
    for d in range(max(dias + [4]) + 1):
        celulas = []
        for h in faixa:
            s = grupos.get((d, h))
            seg = s.seg if s else 0
            celulas.append({'hora': h, 'seg': seg, 'tempo': formatar_tempo(seg),
                            'pessoas': len(s.pessoas) if s else 0,
                            'nivel': 0 if not seg else max(8, int(round(seg * 100.0 / maior)))})
        linhas_mapa.append({'dia': DIAS_SEMANA[d], 'celulas': celulas})
    por_hora = _agrupar(linhas, lambda r: r.hora)
    por_dia = _agrupar(linhas, lambda r: r.dia.weekday())
    pico = max(por_hora, key=lambda h: por_hora[h].seg)
    pico_dia = max(por_dia, key=lambda d: por_dia[d].seg)
    return {'horas': faixa, 'linhas': linhas_mapa, 'pico': '{:02d}h às {:02d}h'.format(pico, pico + 1),
            'pico_dia': DIAS_NOMES[pico_dia]}


# ======================================================================
# Preparação comum às telas
# ======================================================================
def _preparar(ini, fim, area, uid):
    dados = obter_dados(ini, fim)
    pessoas = dados['pessoas']

    def _filtrar(linhas, quem):
        return [r for r in linhas if (not uid or r.uid == uid)
                and (not area or (quem.get(r.uid) or {}).get('area') == area)]

    # Período anterior do mesmo tamanho, só se a auditoria já registrava nele inteiro
    tamanho = (fim - ini).days + 1
    ini_ant, fim_ant = ini - timedelta(days=tamanho), ini - timedelta(days=1)
    historico = _inicio_historico()
    anterior, pessoas_ant = None, {}
    if historico and historico <= ini_ant:
        dados_ant = obter_dados(ini_ant, fim_ant)
        pessoas_ant = dados_ant['pessoas']
        todos = dict(pessoas_ant)
        todos.update(pessoas)       # vale a área mais recente
        anterior = _filtrar(dados_ant['linhas'], todos)
    pausa, final = parametros_tempo()
    base = {
        'opcoes_area': sorted(set(p['area'] for p in pessoas.values())),
        'opcoes_pessoa': sorted([{'id': u, 'nome': p['nome']} for u, p in pessoas.items()],
                                key=lambda x: x['nome'].lower()),
        'area': area, 'usuario_id': uid, 'usuario_nome': (pessoas.get(uid) or {}).get('nome'),
        'pausa': pausa, 'final': final, 'historico': historico, 'tem_anterior': anterior is not None,
        'periodo_anterior': '{} a {}'.format(ini_ant.strftime('%d/%m/%Y'), fim_ant.strftime('%d/%m/%Y')),
        'atualizado': datetime.fromtimestamp(dados['quando']).strftime('%H:%M'),
    }
    return base, _filtrar(dados['linhas'], pessoas), anterior, pessoas, pessoas_ant


def _linhas_pessoas(linhas, pessoas, rotulo_de, total_seg):
    """Uma linha por pessoa, com o que ela mais usa (rotulo_de devolve o nome do aplicativo ou da parte)."""
    grupos = _agrupar(linhas, lambda r: r.uid)
    por_item = {}
    for r in linhas:
        itens = por_item.setdefault(r.uid, {})
        nome = rotulo_de(r)
        itens[nome] = itens.get(nome, 0) + r.seg
    saida = []
    for uid, s in grupos.items():
        itens = sorted(por_item[uid].items(), key=lambda x: -x[1])
        saida.append(dict(s.dados(), uid=uid, nome=(pessoas.get(uid) or {}).get('nome', '-'),
                          area=(pessoas.get(uid) or {}).get('area', SEM_AREA), pct=_pct(s.seg, total_seg),
                          qtde_itens=len(itens),
                          itens=[{'nome': n, 'tempo': formatar_tempo(t)} for n, t in itens[:3]]))
    saida.sort(key=lambda x: (-x['seg'], x['nome'].lower()))
    return saida


def _marcar_barras(itens, medidas=('seg', 'acoes', 'pessoas', 'usos')):
    for m in medidas:
        maior = max([i[m] for i in itens] or [0])
        for i in itens:
            i['barra_' + m] = _pct(i[m], maior)


# ======================================================================
# Tela geral
# ======================================================================
def montar_geral(ini, fim, area='', uid=None):
    base, linhas, anterior, pessoas, _ant = _preparar(ini, fim, area, uid)
    apps = catalogo()
    do_app = [r for r in linhas if r.app]
    gerais = _somar([r for r in linhas if not r.app])
    total = _somar(do_app)
    grupos = _agrupar(do_app, lambda r: r.app)
    grupos_ant = _agrupar([r for r in anterior if r.app], lambda r: r.app) if anterior is not None else None

    lista = []
    for chave, a in apps.items():
        s = grupos.get(chave) or Soma()
        ant = None
        if grupos_ant is not None:
            ant = grupos_ant[chave].seg if chave in grupos_ant else 0
        lista.append(dict(s.dados(), chave=chave, nome=a['nome'], icone=a['icone'], categoria=a['categoria'],
                          pct=_pct(s.seg, total.seg), variacao=_variacao(s.seg, ant),
                          tem_partes=len(partes_do_aplicativo(a)) > 0))
    lista.sort(key=lambda x: (-x['seg'], -x['acoes'], x['nome'].lower()))
    _marcar_barras(lista)
    usados = [a for a in lista if a['usos']]
    sem_uso = [a for a in lista if not a['usos']]
    for i, a in enumerate(usados, start=1):
        a['posicao'] = i

    nomes = dict((c, a['nome']) for c, a in apps.items())
    seg_ant = sum(r.seg for r in anterior if r.app) if anterior is not None else None
    return dict(base, apps=lista, usados=usados, sem_uso=sem_uso,
                menos_usados=list(reversed(usados[-5:])) if len(usados) > 5 else [],
                total=dict(total.dados(), variacao=_variacao(total.seg, seg_ant)),
                gerais=gerais.dados(), qtde_apps=len(lista),
                pessoas=_linhas_pessoas(do_app, pessoas, lambda r: nomes[r.app], total.seg),
                evolucao=_evolucao(do_app, ini, fim), horarios=_horarios(do_app))


# ======================================================================
# Tela de um aplicativo
# ======================================================================
def montar_aplicativo(chave, ini, fim, area='', uid=None, parte=''):
    apps = catalogo()
    if chave not in apps:
        return None
    info = apps[chave]
    base, linhas, anterior, pessoas, pessoas_ant = _preparar(ini, fim, area, uid)
    total_portal = sum(r.seg for r in linhas if r.app)
    todas = [r for r in linhas if r.app == chave]
    ant = [r for r in anterior if r.app == chave] if anterior is not None else None

    # Subaplicativos: sempre todos, inclusive os sem uso
    definicao = partes_do_aplicativo(info)
    nomes_partes = dict((c, n) for c, n, _i in definicao)
    if parte not in nomes_partes:
        parte = ''
    grupos = _agrupar(todas, lambda r: r.parte)
    grupos_ant = _agrupar(ant, lambda r: r.parte) if ant is not None else None
    seg_app = sum(r.seg for r in todas)
    partes = []
    for c, n, icone in definicao:
        s = grupos.get(c) or Soma()
        seg_ant = None
        if grupos_ant is not None:
            seg_ant = grupos_ant[c].seg if c in grupos_ant else 0
        partes.append(dict(s.dados(), chave=c, nome=n, icone=icone, pct=_pct(s.seg, seg_app),
                           variacao=_variacao(s.seg, seg_ant)))
    partes.sort(key=lambda x: (-x['seg'], -x['acoes'], x['nome'].lower()))
    _marcar_barras(partes)

    # Quadro pessoa x subaplicativo
    quadro = None
    com_uso = [p for p in partes if p['usos']]
    if len(com_uso) > 1:
        celulas = _agrupar(todas, lambda r: (r.uid, r.parte))
        por_pessoa = _agrupar(todas, lambda r: r.uid)
        maior = max(s.seg for s in celulas.values()) or 1
        quadro = {'colunas': com_uso, 'linhas': []}
        for u, s in sorted(por_pessoa.items(), key=lambda x: -x[1].seg):
            cel = []
            for p in com_uso:
                c = celulas.get((u, p['chave']))
                seg = c.seg if c else 0
                cel.append({'tempo': formatar_tempo(seg) if c else '', 'dias': len(c.dias) if c else 0,
                            'nivel': max(8, int(round(seg * 100.0 / maior))) if c else 0})
            quadro['linhas'].append({'uid': u, 'nome': pessoas[u]['nome'], 'area': pessoas[u]['area'],
                                     'total': formatar_tempo(s.seg), 'celulas': cel})

    selecao = [r for r in todas if r.parte == parte] if parte else todas
    selecao_ant = ([r for r in ant if r.parte == parte] if parte else ant) if ant is not None else None
    total = _somar(selecao)

    # Quem usava no período anterior e não usou neste
    pararam = []
    if selecao_ant is not None and not uid:
        for u, s in _agrupar(selecao_ant, lambda r: r.uid).items():
            if u not in total.pessoas:
                p = pessoas.get(u) or pessoas_ant.get(u) or {}
                pararam.append(dict(s.dados(), uid=u, nome=p.get('nome', '-'), area=p.get('area', SEM_AREA)))
        pararam.sort(key=lambda x: -x['seg'])

    areas = []
    for a, s in _agrupar(selecao, lambda r: pessoas[r.uid]['area']).items():
        areas.append(dict(s.dados(), nome=a, pct=_pct(s.seg, total.seg)))
    areas.sort(key=lambda x: -x['seg'])
    _marcar_barras(areas)

    telas = []
    for rota, s in _agrupar(selecao, lambda r: r.rota).items():
        telas.append(dict(s.dados(), rota=rota, nome=nome_da_tela(rota), pct=_pct(s.seg, total.seg)))
    telas.sort(key=lambda x: (-x['seg'], -x['acoes']))

    seg_ant = sum(r.seg for r in selecao_ant) if selecao_ant is not None else None
    lista_pessoas = _linhas_pessoas(selecao, pessoas, lambda r: nomes_partes.get(r.parte, info['nome']), total.seg)
    return dict(base, info=info, partes=partes, parte=parte, parte_nome=nomes_partes.get(parte),
                quadro=quadro, total=dict(total.dados(), variacao=_variacao(total.seg, seg_ant)),
                pct_portal=_pct(total.seg, total_portal), pessoas=lista_pessoas, pararam=pararam, areas=areas,
                telas=telas, evolucao=_evolucao(selecao, ini, fim), horarios=_horarios(selecao))


# ======================================================================
# Exportação
# ======================================================================
def linhas_exportacao(ini, fim, area='', uid=None):
    """(por aplicativo, por subaplicativo, pessoa x subaplicativo) para o Excel."""
    _base, linhas, _anterior, pessoas, _ant = _preparar(ini, fim, area, uid)
    apps = catalogo()
    nomes_partes = {}
    subs = []
    grupos = _agrupar([r for r in linhas if r.app], lambda r: (r.app, r.parte))
    for chave, a in apps.items():
        for c, n, _i in partes_do_aplicativo(a):
            nomes_partes[(chave, c)] = n
            subs.append(dict((grupos.get((chave, c)) or Soma()).dados(), app=a['nome'], parte=n))
    detalhe = []
    for (u, app, p), s in _agrupar([r for r in linhas if r.app], lambda r: (r.uid, r.app, r.parte)).items():
        detalhe.append(dict(s.dados(), nome=pessoas[u]['nome'], area=pessoas[u]['area'], app=apps[app]['nome'],
                            parte=nomes_partes.get((app, p), '')))
    detalhe.sort(key=lambda x: (x['nome'].lower(), -x['seg']))
    return subs, detalhe
