# -*- coding: utf-8 -*-
"""
app/auditoria_v2/impacto.py
Impacto do Portal: horas economizadas e mapa de uso / dependência por área.

Fonte dos dados (nada fixo no front-end):
    BDG.AUD_TB001_REQUISICAO       -> cada uso do portal (usuário, área, aplicativo, tipo de ação)
    BDG.AUD_TB008_TEMPO_PROCESSO   -> estimativa de minutos economizados por aplicativo e unidade
    BDG.AUD_TB006_APLICATIVO       -> nome e categoria de cada aplicativo
    BDG.AUD_TB007_CONFIG           -> aplicativos ignorados, horas da jornada, custo da hora
    BDG.PES_TB001_EMPREGADOS       -> empregados ativos por superintendência (base da adoção)
    BDG.APK_TB002_USUARIOS         -> usuários cadastrados no portal
    BDG.PAR_TB020_CALENDARIO       -> dias úteis do período (DIA_UTIL = 1)

Otimização:
    - Só consultas AGREGADAS no banco (GROUP BY), nunca linha a linha.
    - Os agregados brutos ficam em cache por 10 minutos por período; as estimativas de
      tempo são aplicadas depois, em memória (editar uma estimativa vale na hora).
    - Índice de cobertura IX_AUD_TB001_IMPACTO (script sql/auditoria_v2_tabelas.sql).

Compatível com Python 3.9 e 3.12.
"""

import threading
import time
from collections import OrderedDict
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from sqlalchemy import Integer, and_, cast, func, literal_column, text

from app import db
from app.auditoria_v2 import config as aud_config
from app.models.auditoria_v2 import AudAplicativo, AudRequisicao, AudTempoProcesso

# Tipos de ação que representam USO de um processo (erros, logins e acessos negados não contam)
TIPOS_UTEIS = ('ACESSO', 'CONSULTA', 'SUBMISSAO', 'ALTERACAO', 'EXPORTACAO')

# Unidades de medida das estimativas de tempo
UNIDADES = OrderedDict([
    ('USO_DIARIO', 'Uso por pessoa por dia (cada pessoa que usou o aplicativo no dia)'),
    ('EXPORTACAO', 'Cada exportação / relatório baixado'),
    ('ALTERACAO', 'Cada gravação de dados (inclusão, alteração ou exclusão)'),
    ('SUBMISSAO', 'Cada formulário enviado'),
    ('CONSULTA', 'Cada consulta de dados na tela'),
])
UNIDADES_CURTAS = {'USO_DIARIO': 'Uso/dia', 'EXPORTACAO': 'Exportação', 'ALTERACAO': 'Gravação',
                   'SUBMISSAO': 'Formulário', 'CONSULTA': 'Consulta'}

# Índice de dependência (0 a 100) = soma ponderada dos componentes abaixo
PESOS = OrderedDict([('adocao', Decimal('0.4')), ('frequencia', Decimal('0.4')), ('amplitude', Decimal('0.2'))])
EXPLICACAO_INDICE = [
    ('Adoção (40%)', 'pessoas da área que usaram o portal no período ÷ empregados ativos da área'),
    ('Frequência (40%)', 'média de dias em que cada usuário da área usou o portal ÷ dias úteis do período'),
    ('Amplitude (20%)', 'aplicativos usados pela área ÷ maior número de aplicativos usados por uma área'),
]
NIVEIS = [(60, 'Alta', 'success'), (30, 'Média', 'warning'), (0, 'Baixa', 'secondary')]

SEM_AREA = 'SEM ÁREA'
MAX_APPS_MAPA = 15
_TTL_CACHE = 600
_MAX_CACHE = 20
_MESES = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez']

_lock = threading.Lock()
_cache = OrderedDict()


# ======================================================================
# Auxiliares
# ======================================================================
def _eh_mssql():
    return db.engine.dialect.name == 'mssql'


def _expr_dia(coluna):
    # CONVERT(DATE, x) explícito: sem depender da versão detectada pelo dialeto
    return func.convert(literal_column('DATE'), coluna) if _eh_mssql() else func.date(coluna)


def _expr_mes(coluna):
    """AAAAMM como inteiro. Sem parâmetros ligados (bind) para o GROUP BY funcionar no SQL Server."""
    if _eh_mssql():
        return func.year(coluna) * literal_column('100') + func.month(coluna)
    return cast(func.strftime('%Y%m', coluna), Integer)


def _area(valor):
    return (valor or '').strip().upper() or SEM_AREA


def _dec(valor, padrao=Decimal('0')):
    if valor is None or valor == '':
        return padrao
    try:
        return Decimal(str(valor).strip().replace(',', '.'))
    except (InvalidOperation, ValueError):
        return padrao


def _r2(valor):
    return Decimal(valor).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)


def _meses_do_periodo(ini, fim):
    meses = []
    a, m = ini.year, ini.month
    while (a, m) <= (fim.year, fim.month):
        meses.append(a * 100 + m)
        m += 1
        if m > 12:
            a, m = a + 1, 1
    return meses


def rotulo_mes(aaaamm):
    return '{}/{}'.format(_MESES[aaaamm % 100 - 1], aaaamm // 100)


def ignorados():
    return tuple(sorted(aud_config.obter_lista('IMPACTO_IGNORAR_APPS')))


def nivel_dependencia(indice):
    for minimo, rotulo, cor in NIVEIS:
        if indice >= minimo:
            return rotulo, cor
    return NIVEIS[-1][1], NIVEIS[-1][2]


def invalidar_cache():
    with _lock:
        _cache.clear()


# ======================================================================
# Consultas agregadas (cache)
# ======================================================================
def _condicoes(ini, fim, lista_ignorar):
    conds = [
        AudRequisicao.DT_INICIO >= datetime.combine(ini, datetime.min.time()),
        AudRequisicao.DT_INICIO < datetime.combine(fim + timedelta(days=1), datetime.min.time()),
        AudRequisicao.USUARIO_ID.isnot(None),
        AudRequisicao.BLUEPRINT.isnot(None),
        AudRequisicao.TIPO_ACAO.in_(TIPOS_UTEIS),
    ]
    if lista_ignorar:
        conds.append(AudRequisicao.BLUEPRINT.notin_(list(lista_ignorar)))
    return and_(*conds)


def _consultar(ini, fim, lista_ignorar):
    s = db.session
    R = AudRequisicao
    filtro = _condicoes(ini, fim, lista_ignorar)
    mes = _expr_mes(R.DT_INICIO)
    dia = _expr_dia(R.DT_INICIO)

    # 1) Ações por aplicativo x área x mês x tipo
    por_tipo = s.query(R.BLUEPRINT, R.USUARIO_AREA, mes.label('mes'), R.TIPO_ACAO, func.count(R.ID)) \
        .filter(filtro).group_by(R.BLUEPRINT, R.USUARIO_AREA, mes, R.TIPO_ACAO).all()

    # 2) Usos diários (pessoa x aplicativo x dia) por aplicativo x área x mês
    sub_uso = s.query(R.BLUEPRINT.label('bp'), R.USUARIO_AREA.label('area'), R.USUARIO_ID.label('uid'),
                      dia.label('dia'), mes.label('mes')).filter(filtro).distinct().subquery()
    usos = s.query(sub_uso.c.bp, sub_uso.c.area, sub_uso.c.mes, func.count()) \
        .group_by(sub_uso.c.bp, sub_uso.c.area, sub_uso.c.mes).all()

    # 3) Pessoas distintas por aplicativo (geral e por área)
    pessoas_app = s.query(R.BLUEPRINT, func.count(func.distinct(R.USUARIO_ID))) \
        .filter(filtro).group_by(R.BLUEPRINT).all()
    pessoas_app_area = s.query(R.BLUEPRINT, R.USUARIO_AREA, func.count(func.distinct(R.USUARIO_ID))) \
        .filter(filtro).group_by(R.BLUEPRINT, R.USUARIO_AREA).all()

    # 4) Por área: pessoas distintas e "pessoa-dias" de uso
    sub_dia = s.query(R.USUARIO_AREA.label('area'), R.USUARIO_ID.label('uid'), dia.label('dia')) \
        .filter(filtro).distinct().subquery()
    areas = s.query(sub_dia.c.area, func.count(func.distinct(sub_dia.c.uid)), func.count()) \
        .group_by(sub_dia.c.area).all()

    # 5) Pessoas distintas por mês (geral e por área) e no período
    pessoas_mes = s.query(mes, func.count(func.distinct(R.USUARIO_ID))).filter(filtro).group_by(mes).all()
    pessoas_mes_area = s.query(mes, R.USUARIO_AREA, func.count(func.distinct(R.USUARIO_ID))) \
        .filter(filtro).group_by(mes, R.USUARIO_AREA).all()
    pessoas_total = s.query(func.count(func.distinct(R.USUARIO_ID))).filter(filtro).scalar() or 0

    # 6) Acessos ao portal (logins), sem filtro de aplicativo
    logins = s.query(R.USUARIO_AREA, func.count(R.ID)).filter(
        R.DT_INICIO >= datetime.combine(ini, datetime.min.time()),
        R.DT_INICIO < datetime.combine(fim + timedelta(days=1), datetime.min.time()),
        R.TIPO_ACAO == 'LOGIN').group_by(R.USUARIO_AREA).all()

    inicio_dados = s.query(func.min(R.DT_INICIO)).scalar()
    # Frequência, ritmo anual e pessoas equivalentes usam só os dias úteis em que a
    # Auditoria V2 já registrava (antes dela não há dado de uso, e não é "zero uso").
    ini_efetivo = ini
    if inicio_dados is not None:
        dia_inicio = inicio_dados.date() if isinstance(inicio_dados, datetime) else \
            datetime.strptime(str(inicio_dados)[:10], '%Y-%m-%d').date()
        ini_efetivo = min(max(ini, dia_inicio), fim)

    return {
        'por_tipo': [(bp, _area(a), int(m), t, int(q)) for bp, a, m, t, q in por_tipo],
        'usos': [(bp, _area(a), int(m), int(q)) for bp, a, m, q in usos],
        'pessoas_app': dict((bp, int(q)) for bp, q in pessoas_app),
        'pessoas_app_area': [(bp, _area(a), int(q)) for bp, a, q in pessoas_app_area],
        'areas': [(_area(a), int(p), int(d)) for a, p, d in areas],
        'pessoas_mes': dict((int(m), int(q)) for m, q in pessoas_mes),
        'pessoas_mes_area': [(int(m), _area(a), int(q)) for m, a, q in pessoas_mes_area],
        'pessoas_total': int(pessoas_total),
        'logins': [(_area(a), int(q)) for a, q in logins],
        'inicio_dados': inicio_dados,
        'ini_efetivo': ini_efetivo,
        'dias_uteis': _dias_uteis(ini_efetivo, fim),
        'dias_uteis_ano': _dias_uteis(date(fim.year, 1, 1), date(fim.year, 12, 31)),
        'empregados': _contagem_por_area("""
            SELECT UPPER(LTRIM(RTRIM(COALESCE(E.sgSuperintendencia, '')))) AS AREA, COUNT(*) AS QTDE
            FROM (SELECT pkPessoa, sgSuperintendencia, fkStatus,
                         ROW_NUMBER() OVER (PARTITION BY pkPessoa ORDER BY DT_REFERENCIA DESC) AS RN
                  FROM BDG.PES_TB001_EMPREGADOS) E
            WHERE E.RN = 1 AND E.fkStatus = 1
            GROUP BY UPPER(LTRIM(RTRIM(COALESCE(E.sgSuperintendencia, ''))))
        """),
        'cadastrados': _contagem_por_area("""
            SELECT UPPER(LTRIM(RTRIM(COALESCE(E.sgSuperintendencia, '')))) AS AREA, COUNT(*) AS QTDE
            FROM BDG.APK_TB002_USUARIOS U
            LEFT JOIN (SELECT pkPessoa, sgSuperintendencia,
                              ROW_NUMBER() OVER (PARTITION BY pkPessoa ORDER BY DT_REFERENCIA DESC) AS RN
                       FROM BDG.PES_TB001_EMPREGADOS) E
                   ON E.pkPessoa = U.FK_PESSOA AND E.RN = 1
            WHERE U.ATIVO = 1 AND U.DELETED_AT IS NULL
            GROUP BY UPPER(LTRIM(RTRIM(COALESCE(E.sgSuperintendencia, ''))))
        """),
    }


def _contagem_por_area(sql):
    try:
        resultado = {}
        for area, qtde in db.session.execute(text(sql)).fetchall():
            chave = _area(area)
            resultado[chave] = resultado.get(chave, 0) + int(qtde or 0)
        return resultado
    except Exception:
        db.session.rollback()
        return {}


def _dias_uteis(ini, fim):
    """Dias úteis pela fonte oficial (PAR_TB020_CALENDARIO). 0 se o calendário não cobrir o período."""
    try:
        valor = db.session.execute(
            text('SELECT COUNT(*) FROM BDG.PAR_TB020_CALENDARIO WHERE DIA >= :i AND DIA <= :f AND DIA_UTIL = 1'),
            {'i': ini, 'f': fim}).scalar()
        return int(valor or 0)
    except Exception:
        db.session.rollback()
        return 0


def agregados(ini, fim):
    """Agregados brutos do período, com cache de 10 minutos (chave: período + aplicativos ignorados)."""
    lista_ignorar = ignorados()
    chave = (ini, fim, lista_ignorar)
    agora_ts = time.time()
    with _lock:
        item = _cache.get(chave)
        if item and agora_ts - item[0] < _TTL_CACHE:
            return item[1], item[0]
    dados = _consultar(ini, fim, lista_ignorar)
    with _lock:
        _cache[chave] = (agora_ts, dados)
        while len(_cache) > _MAX_CACHE:
            _cache.popitem(last=False)
    return dados, agora_ts


# ======================================================================
# Estimativas de tempo
# ======================================================================
def estimativas_ativas():
    """{blueprint: {unidade: minutos_economizados}} das estimativas ativas."""
    resultado = {}
    # IN_ATIVO == True gera "= 1" (o .is_(True) gera "IS 1", que o SQL Server não aceita)
    linhas = AudTempoProcesso.query.filter(AudTempoProcesso.DELETED_AT.is_(None),
                                           AudTempoProcesso.IN_ATIVO == True).all()  # noqa: E712
    for e in linhas:
        economia = _dec(e.MIN_MANUAL) - _dec(e.MIN_PORTAL)
        if economia > 0:
            resultado.setdefault(e.BLUEPRINT, {})[e.UNIDADE] = economia
    return resultado


def info_aplicativos():
    """{blueprint: {'nome', 'categoria'}} a partir de AUD_TB006_APLICATIVO."""
    return dict((a.BLUEPRINT, {'nome': a.NO_APLICATIVO, 'categoria': a.CATEGORIA})
                for a in AudAplicativo.query.all())


def _nome_app(apps, bp):
    info = apps.get(bp)
    return info['nome'] if info else aud_config.nome_padrao_blueprint(bp)


# ======================================================================
# Montagem da tela
# ======================================================================
def _novo_acumulador():
    return {'usos': 0, 'EXPORTACAO': 0, 'ALTERACAO': 0, 'SUBMISSAO': 0, 'CONSULTA': 0, 'ACESSO': 0,
            'minutos': Decimal('0'), 'apps': set(), 'areas': set()}


def montar_impacto(ini, fim, area_sel=''):
    dados, gerado_ts = agregados(ini, fim)
    estim = estimativas_ativas()
    apps = info_aplicativos()
    horas_dia = Decimal(aud_config.obter_int('IMPACTO_HORAS_DIA', 8) or 8)
    custo_hora = _dec(aud_config.obter('IMPACTO_CUSTO_HORA'))
    area_sel = (area_sel or '').strip().upper()

    # Ocorrências por (bp, área, mês) em cada unidade
    ocorrencias = {}
    for bp, area, mes, tipo, qtde in dados['por_tipo']:
        ocorrencias.setdefault((bp, area, mes), {})[tipo] = qtde
    for bp, area, mes, qtde in dados['usos']:
        ocorrencias.setdefault((bp, area, mes), {})['USO_DIARIO'] = qtde

    por_area = {}
    por_app = {}
    por_mes = dict((m, {'minutos': Decimal('0'), 'usos': 0}) for m in _meses_do_periodo(ini, fim))
    mapa = {}

    for (bp, area, mes), occ in ocorrencias.items():
        regras = estim.get(bp, {})
        minutos = sum((Decimal(occ.get(u, 0)) * m for u, m in regras.items()), Decimal('0'))
        usos = occ.get('USO_DIARIO', 0)

        acc_area = por_area.setdefault(area, _novo_acumulador())
        _somar(acc_area, occ, usos, minutos)
        if usos:
            acc_area['apps'].add(bp)
            mapa[(area, bp)] = mapa.get((area, bp), 0) + usos

        if area_sel and area != area_sel:
            continue
        acc_app = por_app.setdefault(bp, _novo_acumulador())
        _somar(acc_app, occ, usos, minutos)
        if usos:
            acc_app['areas'].add(area)
        if mes in por_mes:
            por_mes[mes]['minutos'] += minutos
            por_mes[mes]['usos'] += usos

    dias_uteis = dados['dias_uteis']
    dias_uteis_ano = dados['dias_uteis_ano']
    logins_area = {}
    for area, qtde in dados['logins']:
        logins_area[area] = logins_area.get(area, 0) + qtde

    # -------- Dependência por área --------
    pessoas_area = {}
    for area, pessoas, pessoa_dias in dados['areas']:
        p, d = pessoas_area.get(area, (0, 0))
        pessoas_area[area] = (p + pessoas, d + pessoa_dias)
    max_apps = max([len(a['apps']) for a in por_area.values()] or [0])
    lista_areas = []
    for area, acc in por_area.items():
        pessoas, pessoa_dias = pessoas_area.get(area, (0, 0))
        empregados = dados['empregados'].get(area, 0) if area != SEM_AREA else 0
        dias_medios = Decimal(pessoa_dias) / Decimal(pessoas) if pessoas else Decimal('0')
        componentes = OrderedDict()
        componentes['adocao'] = min(Decimal('1'), Decimal(pessoas) / Decimal(empregados)) if empregados else None
        componentes['frequencia'] = min(Decimal('1'), dias_medios / Decimal(dias_uteis)) if dias_uteis else None
        componentes['amplitude'] = Decimal(len(acc['apps'])) / Decimal(max_apps) if max_apps else None
        peso_usado = sum((PESOS[c] for c, v in componentes.items() if v is not None), Decimal('0'))
        indice = 0
        if peso_usado:
            indice = int(_r2(sum((PESOS[c] * v for c, v in componentes.items() if v is not None), Decimal('0'))
                             / peso_usado * 100).quantize(Decimal('1'), rounding=ROUND_HALF_UP))
        rotulo, cor = nivel_dependencia(indice)
        if area == SEM_AREA:
            # Usuários sem vínculo com o cadastro de empregados: não há como medir dependência da área
            indice, rotulo, cor = None, 'Sem área', 'light'
        horas = acc['minutos'] / Decimal('60')
        top_apps = sorted(acc['apps'], key=lambda b: -mapa.get((area, b), 0))[:3]
        lista_areas.append({
            'area': area, 'empregados': empregados, 'cadastrados': dados['cadastrados'].get(area, 0),
            'pessoas': pessoas, 'logins': logins_area.get(area, 0),
            'adocao_pct': _pct(componentes['adocao']), 'frequencia_pct': _pct(componentes['frequencia']),
            'amplitude_pct': _pct(componentes['amplitude']),
            'dias_medios': float(_r2(dias_medios)), 'qtde_apps': len(acc['apps']),
            'usos': acc['usos'], 'exportacoes': acc['EXPORTACAO'], 'gravacoes': acc['ALTERACAO'],
            'horas': float(_r2(horas)), 'indice': indice, 'nivel': rotulo, 'cor': cor,
            'principais_apps': [_nome_app(apps, b) for b in top_apps],
        })
    lista_areas.sort(key=lambda x: (x['indice'] is None, -(x['indice'] or 0), -x['usos']))

    # -------- Por aplicativo --------
    pessoas_app = dados['pessoas_app']
    if area_sel:
        pessoas_app = dict((bp, q) for bp, a, q in dados['pessoas_app_area'] if a == area_sel)
    lista_apps = []
    for bp, acc in por_app.items():
        regras = estim.get(bp, {})
        info = apps.get(bp) or {}
        lista_apps.append({
            'blueprint': bp, 'nome': _nome_app(apps, bp), 'categoria': info.get('categoria'),
            'areas': sorted(acc['areas']), 'pessoas': pessoas_app.get(bp, 0), 'usos': acc['usos'],
            'exportacoes': acc['EXPORTACAO'], 'gravacoes': acc['ALTERACAO'], 'formularios': acc['SUBMISSAO'],
            'consultas': acc['CONSULTA'] + acc['ACESSO'],
            'regras': [{'unidade': UNIDADES_CURTAS.get(u, u), 'minutos': float(_r2(m))} for u, m in regras.items()],
            'horas': float(_r2(acc['minutos'] / Decimal('60'))), 'tem_estimativa': bool(regras),
        })
    lista_apps.sort(key=lambda x: (-x['horas'], -x['usos']))

    # -------- Mapa área x aplicativo (usos) --------
    apps_mapa = [a['blueprint'] for a in sorted(lista_apps, key=lambda x: -x['usos'])
                 if a['usos']][:MAX_APPS_MAPA] if not area_sel else []
    if not area_sel:
        maior = max([mapa.get((a['area'], bp), 0) for a in lista_areas for bp in apps_mapa] or [0])
        linhas_mapa = []
        for a in sorted(lista_areas, key=lambda x: -x['usos']):
            celulas = []
            for bp in apps_mapa:
                q = mapa.get((a['area'], bp), 0)
                celulas.append({'qtde': q, 'alfa': round(0.08 + 0.85 * q / maior, 2) if (q and maior) else 0,
                                'escuro': bool(maior and q / maior > 0.55)})
            linhas_mapa.append({'area': a['area'], 'celulas': celulas})
        mapa_uso = {'colunas': [_nome_app(apps, bp) for bp in apps_mapa], 'linhas': linhas_mapa}
    else:
        mapa_uso = None

    # -------- Totais (respeitando o filtro de área) --------
    if area_sel:
        base = por_area.get(area_sel, _novo_acumulador())
        pessoas_ativas = pessoas_area.get(area_sel, (0, 0))[0]
        logins = logins_area.get(area_sel, 0)
        pessoas_mes = dict((m, q) for m, a, q in dados['pessoas_mes_area'] if a == area_sel)
        empregados_base = dados['empregados'].get(area_sel, 0)
    else:
        base = _novo_acumulador()
        for acc in por_area.values():
            for chave in ('usos', 'EXPORTACAO', 'ALTERACAO', 'SUBMISSAO', 'CONSULTA', 'ACESSO'):
                base[chave] += acc[chave]
            base['minutos'] += acc['minutos']
            base['apps'] |= acc['apps']
        pessoas_ativas = dados['pessoas_total']
        logins = sum(logins_area.values())
        pessoas_mes = dados['pessoas_mes']
        empregados_base = sum(dados['empregados'].values())

    horas_total = base['minutos'] / Decimal('60')
    apps_usados = [bp for bp, acc in por_app.items() if acc['usos']]
    com_estimativa = [bp for bp in apps_usados if estim.get(bp)]
    kpis = {
        'horas': float(_r2(horas_total)),
        'dias_trabalho': float(_r2(horas_total / horas_dia)) if horas_dia else 0,
        'pessoas_tempo_integral': float(_r2(horas_total / (horas_dia * dias_uteis))) if (horas_dia and dias_uteis) else None,
        'ritmo_anual': float(_r2(horas_total / dias_uteis * dias_uteis_ano)) if (dias_uteis and dias_uteis_ano) else None,
        'valor': float(_r2(horas_total * custo_hora)) if custo_hora > 0 else None,
        'usos': base['usos'],
        'interacoes': sum(base[c] for c in ('EXPORTACAO', 'ALTERACAO', 'SUBMISSAO', 'CONSULTA', 'ACESSO')),
        'exportacoes': base['EXPORTACAO'], 'gravacoes': base['ALTERACAO'],
        'logins': logins, 'pessoas': pessoas_ativas, 'empregados': empregados_base,
        'adocao_pct': _pct(min(Decimal('1'), Decimal(pessoas_ativas) / Decimal(empregados_base)))
        if empregados_base else None,
        'areas': len([a for a in por_area.values() if a['usos']]),
        'apps_usados': len(apps_usados), 'apps_com_estimativa': len(com_estimativa),
        'cobertura_pct': _pct(Decimal(len(com_estimativa)) / Decimal(len(apps_usados))) if apps_usados else 0,
        'dias_uteis': dias_uteis,
    }

    serie_mensal = [{'mes': rotulo_mes(m), 'horas': float(_r2(v['minutos'] / Decimal('60'))),
                     'usos': v['usos'], 'pessoas': pessoas_mes.get(m, 0)} for m, v in sorted(por_mes.items())]

    return {
        'kpis': kpis, 'areas': lista_areas, 'apps': lista_apps, 'mapa': mapa_uso,
        'serie_mensal': serie_mensal, 'area_sel': area_sel,
        'opcoes_area': sorted(por_area.keys()),
        'inicio_dados': dados['inicio_dados'],
        'ini_efetivo': dados['ini_efetivo'],
        'gerado_em': datetime.fromtimestamp(gerado_ts),
        'horas_dia': int(horas_dia), 'custo_hora': float(custo_hora),
        'explicacao_indice': EXPLICACAO_INDICE,
        'niveis': [{'minimo': n, 'rotulo': r, 'cor': c} for n, r, c in NIVEIS],
    }


def _somar(acc, occ, usos, minutos):
    acc['usos'] += usos
    for chave in ('EXPORTACAO', 'ALTERACAO', 'SUBMISSAO', 'CONSULTA', 'ACESSO'):
        acc[chave] += occ.get(chave, 0)
    acc['minutos'] += minutos


def _pct(valor):
    if valor is None:
        return None
    return int((Decimal(valor) * 100).quantize(Decimal('1'), rounding=ROUND_HALF_UP))


# ======================================================================
# Apoio à tela de estimativas: ocorrências recentes por aplicativo e unidade
# ======================================================================
def ocorrencias_recentes(dias=90):
    fim = datetime.now().date()
    ini = fim - timedelta(days=dias - 1)
    dados, _ts = agregados(ini, fim)
    resultado = {}
    for bp, _a, _m, tipo, qtde in dados['por_tipo']:
        if tipo in UNIDADES:
            item = resultado.setdefault(bp, {})
            item[tipo] = item.get(tipo, 0) + qtde
    for bp, _a, _m, qtde in dados['usos']:
        item = resultado.setdefault(bp, {})
        item['USO_DIARIO'] = item.get('USO_DIARIO', 0) + qtde
    return resultado, ini, fim
