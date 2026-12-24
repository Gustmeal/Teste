# -*- coding: utf-8 -*-
"""
app/utils/laudos.py
Vencimento de Laudos (SUMOV): consulta, regra de validade, filtros e Excel.

Fonte: BDG.MOV_TB020_IMOVEIS_RM_TOTVS (somente leitura), sem os imóveis vendidos,
excluídos, cancelados, doados e devolvidos ao crédito.

Regra da validade, contada a partir da DT_LAUDO:
    VR_TABELA_PRECO acima de LIMITE_VALOR  -> ANOS_ACIMA anos
    VR_TABELA_PRECO até LIMITE_VALOR       -> ANOS_ATE anos
O prazo é sempre calculado com a data atual. Laudo que vence hoje ainda não está
vencido. Sem data de laudo ou sem valor, o vencimento não é calculado.

Compatível com Python 3.9 e 3.12.
"""

import threading
import time
from collections import OrderedDict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from io import BytesIO

from dateutil.relativedelta import relativedelta
from sqlalchemy import text

from app import db

# ----------------------------------------------------------------------
# Regra de negócio
# ----------------------------------------------------------------------
LIMITE_VALOR = Decimal('180000')
ANOS_ACIMA = 2
ANOS_ATE = 4

# Faixas usadas nas cores, da mais fria (muito prazo) à mais quente (vencido há mais tempo).
# Cada laudo está em uma única faixa.
FAIXAS = OrderedDict([
    ('OK', {'rotulo': 'Mais de 6 meses', 'cor': '#3b5bdb', 'claro': '#DBE4FF', 'icone': 'fa-check'}),
    ('M6', {'rotulo': 'De 3 a 6 meses', 'cor': '#1c8fd6', 'claro': '#D0EBFF', 'icone': 'fa-clock'}),
    ('M3', {'rotulo': 'De 1 a 3 meses', 'cor': '#0f9d8a', 'claro': '#C9F2EA', 'icone': 'fa-clock'}),
    ('M1', {'rotulo': 'De 16 dias a 1 mês', 'cor': '#d9a800', 'claro': '#FFF1B8', 'icone': 'fa-hourglass-half'}),
    ('D15', {'rotulo': 'De 6 a 15 dias', 'cor': '#f08c00', 'claro': '#FFE0B2', 'icone': 'fa-hourglass-half'}),
    ('D5', {'rotulo': 'Até 5 dias', 'cor': '#e8590c', 'claro': '#FFCBA8', 'icone': 'fa-exclamation-triangle'}),
    ('VENCIDO', {'rotulo': 'Vencido há até 1 ano', 'cor': '#d62828', 'claro': '#FFC9C9', 'icone': 'fa-times-circle'}),
    ('VENCIDO_ANTIGO', {'rotulo': 'Vencido há mais de 1 ano', 'cor': '#8a1020', 'claro': '#F1A7AE',
                        'icone': 'fa-times-circle'}),
    ('SEM', {'rotulo': 'Sem cálculo', 'cor': '#7a8194', 'claro': '#E9ECEF', 'icone': 'fa-question-circle'}),
])

# Filtros de prazo da tela: "até X" inclui os prazos menores e não inclui os vencidos
PRAZOS = OrderedDict([
    ('6m', {'rotulo': 'Até 6 meses', 'faixa': 'M6', 'faixas': ('M6', 'M3', 'M1', 'D15', 'D5')}),
    ('3m', {'rotulo': 'Até 3 meses', 'faixa': 'M3', 'faixas': ('M3', 'M1', 'D15', 'D5')}),
    ('1m', {'rotulo': 'Até 1 mês', 'faixa': 'M1', 'faixas': ('M1', 'D15', 'D5')}),
    ('15d', {'rotulo': 'Até 15 dias', 'faixa': 'D15', 'faixas': ('D15', 'D5')}),
    ('5d', {'rotulo': 'Até 5 dias', 'faixa': 'D5', 'faixas': ('D5',)}),
    ('vencido', {'rotulo': 'Vencidos', 'faixa': 'VENCIDO', 'faixas': ('VENCIDO', 'VENCIDO_ANTIGO')}),
    ('ok', {'rotulo': 'Mais de 6 meses', 'faixa': 'OK', 'faixas': ('OK',)}),
    ('sem', {'rotulo': 'Sem data ou sem valor', 'faixa': 'SEM', 'faixas': ('SEM',)}),
])

ORDENS = ('imovel', 'situacao', 'laudo', 'valor', 'vencimento')
MESES = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez']
MESES_GRAFICO = 12

_TTL_MENU = 600
_lock = threading.Lock()
_cache_menu = {'quando': 0.0, 'dia': None, 'dados': None}


# ----------------------------------------------------------------------
# Auxiliares
# ----------------------------------------------------------------------
def _para_data(valor):
    if valor is None:
        return None
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    texto = str(valor).strip()[:10]
    for formato in ('%Y-%m-%d', '%d/%m/%Y'):
        try:
            return datetime.strptime(texto, formato).date()
        except ValueError:
            continue
    return None


def _para_decimal(valor):
    if valor is None or str(valor).strip() == '':
        return None
    try:
        return Decimal(str(valor).strip())
    except InvalidOperation:
        return None


def moeda(valor):
    if valor is None:
        return '-'
    return 'R$ ' + '{:,.2f}'.format(valor).replace(',', 'X').replace('.', ',').replace('X', '.')


def _plural(qtde, um, varios):
    return '{} {}'.format(qtde, um if qtde == 1 else varios)


def _duracao(ini, fim):
    """Texto do intervalo entre duas datas: '12 dias', '3 meses', '1 ano e 2 meses'."""
    d = relativedelta(fim, ini)
    if d.years:
        texto = _plural(d.years, 'ano', 'anos')
        return texto + (' e ' + _plural(d.months, 'mês', 'meses') if d.months else '')
    if d.months:
        texto = _plural(d.months, 'mês', 'meses')
        return texto + (' e ' + _plural(d.days, 'dia', 'dias') if d.days else '')
    return _plural(d.days, 'dia', 'dias')


def anos_validade(valor):
    return ANOS_ACIMA if valor > LIMITE_VALOR else ANOS_ATE


def classificar(vencimento, hoje):
    """Faixa do laudo na data informada. Meses são de calendário, não de 30 dias."""
    if vencimento is None:
        return 'SEM'
    dias = (vencimento - hoje).days
    if dias < 0:
        return 'VENCIDO_ANTIGO' if vencimento < hoje - relativedelta(years=1) else 'VENCIDO'
    if dias <= 5:
        return 'D5'
    if dias <= 15:
        return 'D15'
    for meses, faixa in ((1, 'M1'), (3, 'M3'), (6, 'M6')):
        if vencimento <= hoje + relativedelta(months=meses):
            return faixa
    return 'OK'


# ----------------------------------------------------------------------
# Consulta e cálculo
# ----------------------------------------------------------------------
def buscar_laudos(hoje=None):
    """Todos os imóveis da consulta, com vencimento, dias restantes e faixa calculados."""
    hoje = hoje or date.today()
    linhas = db.session.execute(text("""
        SELECT [IMOVEL],
               [DSC_SITUACAO],
               [DT_LAUDO],
               [VR_TABELA_PRECO]
          FROM [BDG].[MOV_TB020_IMOVEIS_RM_TOTVS] A
         WHERE [DSC_SITUACAO] NOT LIKE 'VENDIDO%'
           AND [DSC_SITUACAO] NOT LIKE 'EXCLU%'
           AND [DSC_SITUACAO] NOT LIKE 'CANCELAD%'
           AND [DSC_SITUACAO] NOT LIKE 'DEVOLVIDO%CR%DITO%'
           AND [DSC_SITUACAO] NOT LIKE 'DOA%'
    """)).fetchall()
    return [_montar(r[0], r[1], r[2], r[3], hoje) for r in linhas]


def _montar(imovel, situacao, dt_laudo, valor, hoje):
    laudo = _para_data(dt_laudo)
    valor = _para_decimal(valor)
    anos = anos_validade(valor) if valor is not None else None
    vencimento = laudo + relativedelta(years=anos) if laudo and anos else None
    faixa = classificar(vencimento, hoje)
    dias = (vencimento - hoje).days if vencimento else None
    if vencimento is None:
        faltam = 'data do laudo' if laudo is None else 'valor'
        texto = 'Sem data e sem valor' if laudo is None and valor is None else 'Falta ' + faltam
        usado = None
    else:
        if dias < 0:
            texto = 'Vencido há ' + _duracao(vencimento, hoje)
        elif dias == 0:
            texto = 'Vence hoje'
        elif dias == 1:
            texto = 'Vence amanhã'
        else:
            texto = 'Vence em ' + _duracao(hoje, vencimento)
        total = (vencimento - laudo).days
        usado = max(0, min(100, (hoje - laudo).days * 100 // total)) if total else 100
    return {'imovel': str(imovel).strip() if imovel is not None else '-', 'situacao': (situacao or '').strip(),
            'laudo': laudo, 'valor': valor, 'valor_fmt': moeda(valor), 'anos': anos, 'vencimento': vencimento,
            'dias': dias, 'faixa': faixa, 'texto': texto, 'usado': usado}


def ler_filtros(args):
    """Filtros da tela a partir da URL, já validados."""
    def _t(nome):
        return (args.get(nome) or '').strip()

    prazo = _t('prazo') if _t('prazo') in PRAZOS else ''
    dias = _t('dias')
    dias = int(dias) if dias.isdigit() and len(dias) <= 5 else None
    if dias is not None:
        prazo = ''      # a quantidade de dias digitada vale no lugar do prazo pronto
    dt_ini, dt_fim = _para_data(_t('dt_ini') or None), _para_data(_t('dt_fim') or None)
    if dt_ini and dt_fim and dt_ini > dt_fim:
        dt_ini, dt_fim = dt_fim, dt_ini
    return {'imovel': _t('imovel'), 'situacao': _t('situacao'),
            'valor': _t('valor') if _t('valor') in ('acima', 'ate') else '',
            'prazo': prazo, 'dias': dias, 'dt_ini': dt_ini, 'dt_fim': dt_fim,
            'ordem': _t('ordem') if _t('ordem') in ORDENS else 'vencimento',
            'dir': 'desc' if _t('dir') == 'desc' else 'asc'}


def filtros_para_url(f):
    """Só os filtros preenchidos, prontos para o url_for."""
    saida = {}
    for nome in ('imovel', 'situacao', 'valor', 'prazo'):
        if f[nome]:
            saida[nome] = f[nome]
    if f['dias'] is not None:
        saida['dias'] = f['dias']
    for nome in ('dt_ini', 'dt_fim'):
        if f[nome]:
            saida[nome] = f[nome].strftime('%Y-%m-%d')
    if (f['ordem'], f['dir']) != ('vencimento', 'asc'):
        saida['ordem'], saida['dir'] = f['ordem'], f['dir']
    return saida


def filtrar_cadastro(laudos, f):
    """Filtros do imóvel (número, situação e valor). Os contadores da tela usam este resultado."""
    busca = f['imovel'].lower()
    return [x for x in laudos
            if (not busca or busca in x['imovel'].lower())
            and (not f['situacao'] or x['situacao'] == f['situacao'])
            and (not f['valor'] or (x['anos'] is not None
                                    and (x['anos'] == ANOS_ACIMA) == (f['valor'] == 'acima')))]


def filtrar_prazo(laudos, f):
    """Filtros de prazo: faixa pronta, quantidade de dias e período de vencimento."""
    faixas = PRAZOS[f['prazo']]['faixas'] if f['prazo'] else None
    saida = []
    for x in laudos:
        if faixas and x['faixa'] not in faixas:
            continue
        if f['dias'] is not None and (x['dias'] is None or not 0 <= x['dias'] <= f['dias']):
            continue
        if f['dt_ini'] and (x['vencimento'] is None or x['vencimento'] < f['dt_ini']):
            continue
        if f['dt_fim'] and (x['vencimento'] is None or x['vencimento'] > f['dt_fim']):
            continue
        saida.append(x)
    return saida


def ordenar(laudos, ordem, direcao):
    """Ordena pelo campo escolhido; quem não tem o dado fica sempre no fim."""
    campo = {'laudo': 'laudo', 'valor': 'valor', 'vencimento': 'vencimento', 'imovel': 'imovel',
             'situacao': 'situacao'}[ordem]
    com = [x for x in laudos if x[campo] not in (None, '')]
    sem = [x for x in laudos if x[campo] in (None, '')]
    if ordem == 'imovel':
        def chave(x):       # números em ordem numérica, depois os códigos com letras
            return (0, int(x['imovel']), '') if x['imovel'].isdigit() else (1, 0, x['imovel'])
    else:
        def chave(x):
            return x[campo]
    com.sort(key=lambda x: x['imovel'])
    com.sort(key=chave, reverse=direcao == 'desc')
    return com + sem


def resumir(laudos, hoje=None):
    """Contadores, próximos vencimentos e linha do tempo."""
    hoje = hoje or date.today()
    por_faixa = dict((c, 0) for c in FAIXAS)
    for x in laudos:
        por_faixa[x['faixa']] += 1
    total = len(laudos)
    prazos = OrderedDict((c, sum(por_faixa[f] for f in p['faixas'])) for c, p in PRAZOS.items())
    proximos = sorted([x for x in laudos if x['dias'] is not None and x['dias'] >= 0],
                      key=lambda x: (x['dias'], x['imovel']))

    inicio = hoje.replace(day=1)
    meses = []
    for i in range(MESES_GRAFICO):
        ini = inicio + relativedelta(months=i)
        meses.append({'rotulo': '{}/{}'.format(MESES[ini.month - 1], ini.strftime('%y')), 'ini': max(ini, hoje),
                      'fim': ini + relativedelta(months=1, days=-1), 'faixas': OrderedDict(), 'total': 0})
    for x in proximos:
        i = (x['vencimento'].year - inicio.year) * 12 + x['vencimento'].month - inicio.month
        if i < MESES_GRAFICO:
            meses[i]['total'] += 1
            meses[i]['faixas'][x['faixa']] = meses[i]['faixas'].get(x['faixa'], 0) + 1
    maior = max(m['total'] for m in meses) or 1
    for m in meses:
        m['altura'] = round(m['total'] * 100.0 / maior, 1)
        m['partes'] = [{'faixa': c, 'qtde': q, 'pct': round(q * 100.0 / m['total'], 2)}
                       for c, q in m['faixas'].items()]
    return {'total': total, 'por_faixa': por_faixa, 'prazos': prazos, 'proximos': proximos[:6],
            'meses': meses,
            'distribuicao': [{'faixa': c, 'qtde': por_faixa[c], 'pct': round(por_faixa[c] * 100.0 / total, 2)}
                             for c in FAIXAS if por_faixa[c]]}


def total_estoque(laudos):
    """Quantidade de imóveis e soma do valor de tabela (quem está sem valor não entra na soma)."""
    return {'qtde': len(laudos),
            'valor': moeda(sum((x['valor'] for x in laudos if x['valor'] is not None), Decimal('0')))}


def alerta_menu():
    """Vencidos e a vencer em 1 mês para o selo do menu da SUMOV (cache de 10 minutos).
    Nunca lança erro: se a consulta falhar, o menu abre sem o selo."""
    agora, hoje = time.time(), date.today()
    with _lock:
        if _cache_menu['dia'] == hoje and agora - _cache_menu['quando'] < _TTL_MENU:
            return _cache_menu['dados']
    dados = None
    try:
        laudos = buscar_laudos(hoje)
        dados = {'vencidos': sum(1 for x in laudos if x['faixa'] in PRAZOS['vencido']['faixas']),
                 'um_mes': sum(1 for x in laudos if x['faixa'] in PRAZOS['1m']['faixas'])}
    except Exception:
        db.session.rollback()
        import traceback
        traceback.print_exc()
    with _lock:
        _cache_menu.update({'quando': agora, 'dia': hoje, 'dados': dados})
    return dados


def descrever_filtros(f):
    """Filtros aplicados, em texto, para o Excel e para a auditoria."""
    partes = []
    if f['imovel']:
        partes.append('Imóvel contém ' + f['imovel'])
    partes.append('Situação: ' + (f['situacao'] or 'todas'))
    if f['valor']:
        partes.append('Valor {} {}'.format('acima de' if f['valor'] == 'acima' else 'até', moeda(LIMITE_VALOR)))
    if f['prazo']:
        partes.append('Vencimento de laudo: ' + PRAZOS[f['prazo']]['rotulo'].lower())
    if f['dias'] is not None:
        partes.append('Vence em até ' + _plural(f['dias'], 'dia', 'dias'))
    if f['dt_ini']:
        partes.append('Data de vencimento a partir de ' + f['dt_ini'].strftime('%d/%m/%Y'))
    if f['dt_fim']:
        partes.append('Data de vencimento até ' + f['dt_fim'].strftime('%d/%m/%Y'))
    return ' | '.join(partes)


# ----------------------------------------------------------------------
# Excel
# ----------------------------------------------------------------------
def gerar_excel(laudos, filtros, usuario, hoje=None):
    """
    Planilha com fórmulas: o vencimento, os dias e a faixa são recalculados pela data
    do dia em que o arquivo é aberto, e a regra (limite e anos) pode ser simulada na aba
    Resumo. Cada fórmula já leva o valor calculado, para aparecer também no Modo Protegido.
    """
    import xlsxwriter

    hoje = hoje or date.today()
    saida = BytesIO()
    wb = xlsxwriter.Workbook(saida, {'in_memory': True})
    wb.set_properties({'title': 'Vencimento de Laudos', 'author': usuario or 'Portal GEINC',
                       'company': 'EMGEA', 'comments': descrever_filtros(filtros)})
    wb.set_calc_mode('auto')

    fonte = {'font_name': 'Calibri', 'font_size': 11, 'valign': 'vcenter'}

    def fmt(**extra):
        return wb.add_format(dict(fonte, **extra))

    NOITE, LINHA, SUAVE = '#1F2A56', '#D9DDEA', '#5B6275'
    f_titulo = fmt(bold=True, font_size=20, font_color='white', bg_color=NOITE, indent=1)
    f_sub = fmt(font_color='#C9D2F5', bg_color=NOITE, indent=1)
    f_secao = fmt(bold=True, font_size=13, font_color=NOITE, bottom=2, bottom_color=NOITE)
    f_cab = fmt(bold=True, font_color='white', bg_color=NOITE, align='center', text_wrap=True, border=1,
                border_color=NOITE)
    f_rot = fmt(font_color=SUAVE, bottom=1, bottom_color=LINHA)
    f_entrada = {'bottom': 1, 'bottom_color': LINHA, 'bg_color': '#FFF9DB', 'font_color': '#1C3FAA', 'bold': True,
                 'align': 'center'}
    f_nota = fmt(font_color=SUAVE, italic=True, text_wrap=True, valign='top', font_size=10)
    borda = {'border': 1, 'border_color': LINHA}
    f_texto, f_centro = fmt(**borda), fmt(align='center', **borda)
    f_data = fmt(num_format='dd/mm/yyyy', align='center', **borda)
    f_moeda = fmt(num_format='R$ #,##0.00', **borda)
    f_int = fmt(num_format='#,##0', align='center', **borda)
    f_pct = fmt(num_format='0.0%', align='center', **borda)
    f_dias = fmt(num_format='#,##0;-#,##0;0', align='center', bold=True, **borda)
    f_total = fmt(bold=True, num_format='#,##0', align='center', bg_color='#EEF1FB', **borda)
    f_total_t = fmt(bold=True, bg_color='#EEF1FB', **borda)
    f_total_p = fmt(bold=True, num_format='0.0%', align='center', bg_color='#EEF1FB', **borda)

    resumo = wb.add_worksheet('Resumo')
    ws = wb.add_worksheet('Laudos')
    agenda = wb.add_worksheet('Agenda')
    n = len(laudos)
    CAB = 3                         # linha do cabeçalho da aba Laudos (base zero)
    ult = CAB + max(n, 1)           # última linha de dados (base zero)

    def coluna(letra):
        return 'Laudos!${0}${1}:${0}${2}'.format(letra, CAB + 2, ult + 1)

    # Células da regra (aba Resumo), usadas por todas as fórmulas
    wb.define_name('DataBase', '=Resumo!$C$7')
    wb.define_name('LimiteValor', '=Resumo!$C$8')
    wb.define_name('AnosAcima', '=Resumo!$C$9')
    wb.define_name('AnosAte', '=Resumo!$C$10')

    # ------------------------------ Laudos ------------------------------
    ws.hide_gridlines(2)
    colunas = [('Imóvel', 18), ('Situação', 34), ('Data do laudo', 15), ('Valor de tabela', 18),
               ('Validade (anos)', 11), ('Data de vencimento', 15), ('Dias para vencer', 12), ('Vencimento de laudo', 26),
               ('Validade usada', 17)]
    ws.merge_range(0, 0, 0, len(colunas) - 1, 'Vencimento de Laudos', f_titulo)
    ws.merge_range(1, 0, 1, len(colunas) - 1, descrever_filtros(filtros), f_sub)
    ws.set_row(0, 32)
    ws.set_row(1, 20)
    ws.set_row(2, 6)
    ws.set_row(CAB, 34)
    for i, (nome, largura) in enumerate(colunas):
        ws.set_column(i, i, largura)
        ws.write(CAB, i, nome, f_cab)

    for i, x in enumerate(laudos):
        r = CAB + 1 + i
        e = r + 1                   # número da linha no Excel
        ws.write_string(r, 0, x['imovel'], f_centro)
        ws.write_string(r, 1, x['situacao'], f_texto)
        if x['laudo']:
            ws.write_datetime(r, 2, datetime.combine(x['laudo'], datetime.min.time()), f_data)
        else:
            ws.write_blank(r, 2, None, f_data)
        if x['valor'] is not None:
            ws.write_number(r, 3, float(x['valor']), f_moeda)
        else:
            ws.write_blank(r, 3, None, f_moeda)
        venc = (x['vencimento'] - date(1899, 12, 30)).days if x['vencimento'] else ''
        ws.write_formula(r, 4, '=IF(D{0}="","",IF(D{0}>LimiteValor,AnosAcima,AnosAte))'.format(e), f_centro,
                         x['anos'] if x['anos'] else '')
        ws.write_formula(r, 5, '=IF(OR(C{0}="",E{0}=""),"",EDATE(C{0},12*E{0}))'.format(e), f_data, venc)
        ws.write_formula(r, 6, '=IF(F{0}="","",F{0}-DataBase)'.format(e), f_dias,
                         x['dias'] if x['dias'] is not None else '')
        ws.write_formula(
            r, 7, ('=IF(F{0}="","{SEM}",IF(G{0}<0,IF(F{0}<EDATE(DataBase,-12),"{VENCIDO_ANTIGO}","{VENCIDO}"),'
                   'IF(G{0}<=5,"{D5}",IF(G{0}<=15,"{D15}",IF(F{0}<=EDATE(DataBase,1),"{M1}",'
                   'IF(F{0}<=EDATE(DataBase,3),"{M3}",IF(F{0}<=EDATE(DataBase,6),"{M6}","{OK}")))))))').format(
                       e, **dict((c, f['rotulo']) for c, f in FAIXAS.items())),
            f_centro, FAIXAS[x['faixa']]['rotulo'])
        ws.write_formula(r, 8, '=IF(F{0}="","",MAX(0,MIN(1,(DataBase-C{0})/(F{0}-C{0}))))'.format(e), f_pct,
                         max(0.0, min(1.0, (hoje - x['laudo']).days / float((x['vencimento'] - x['laudo']).days)))
                         if x['vencimento'] else '')
    if not n:
        ws.merge_range(CAB + 1, 0, CAB + 1, len(colunas) - 1, 'Nenhum laudo com esses filtros.', f_centro)
    ws.autofilter(CAB, 0, ult, len(colunas) - 1)
    ws.freeze_panes(CAB + 1, 1)
    ws.ignore_errors({'number_stored_as_text': 'A{}:A{}'.format(CAB + 2, ult + 1)})
    for f in FAIXAS.values():
        ws.conditional_format(CAB + 1, 6, ult, 7, {
            'type': 'formula', 'criteria': '=$H{}="{}"'.format(CAB + 2, f['rotulo']),
            'format': wb.add_format({'bg_color': f['claro'], 'font_color': '#1B1F2B'})})
    ws.conditional_format(CAB + 1, 8, ult, 8, {
        'type': 'data_bar', 'bar_color': '#8FA3E8', 'bar_solid': True, 'min_type': 'num', 'max_type': 'num',
        'min_value': 0, 'max_value': 1})
    ws.set_landscape()
    ws.set_paper(9)
    ws.fit_to_pages(1, 0)
    ws.repeat_rows(CAB)
    ws.set_footer('&LPortal GEINC - Vencimento de Laudos&RPágina &P de &N')

    # ------------------------------ Resumo ------------------------------
    resumo.hide_gridlines(2)
    resumo.set_column(0, 0, 2)
    resumo.set_column(1, 1, 34)
    resumo.set_column(2, 3, 16)
    resumo.set_column(4, 12, 14)
    resumo.merge_range('A1:M1', 'Vencimento de Laudos', f_titulo)
    resumo.merge_range('A2:M2', 'Gerado em {} por {}'.format(datetime.now().strftime('%d/%m/%Y às %H:%M'),
                                                            usuario or '-'), f_sub)
    resumo.merge_range('A3:M3', 'Filtros: ' + descrever_filtros(filtros), f_sub)
    resumo.set_row(0, 34)
    resumo.write('B5', 'Regra usada no cálculo', f_secao)
    resumo.write('C5', '', f_secao)
    resumo.write('D5', '', f_secao)
    resumo.merge_range('B6:D6', 'Células amarelas podem ser alteradas para simular.', f_nota)
    resumo.write('B7', 'Data de referência', f_rot)
    resumo.write_formula('C7', '=TODAY()', fmt(num_format='dd/mm/yyyy', **f_entrada),
                         (hoje - date(1899, 12, 30)).days)
    resumo.write('B8', 'Limite do valor de tabela', f_rot)
    resumo.write_number('C8', float(LIMITE_VALOR), fmt(num_format='R$ #,##0.00', **f_entrada))
    resumo.write('B9', 'Anos de validade acima do limite', f_rot)
    resumo.write_number('C9', ANOS_ACIMA, fmt(**f_entrada))
    resumo.write('B10', 'Anos de validade até o limite', f_rot)
    resumo.write_number('C10', ANOS_ATE, fmt(**f_entrada))

    contagem = resumir(laudos, hoje)['por_faixa']
    resumo.write('B12', 'Laudos por vencimento', f_secao)
    resumo.write('C12', '', f_secao)
    resumo.write('D12', '', f_secao)
    for c, nome in enumerate(('Vencimento de laudo', 'Laudos', '% do total')):
        resumo.write(12, 1 + c, nome, f_cab)
    primeira = 13
    ordem = list(reversed([c for c in FAIXAS if c != 'SEM'])) + ['SEM']
    fim = primeira + len(ordem)
    for i, c in enumerate(ordem):
        r = primeira + i
        resumo.write(r, 1, FAIXAS[c]['rotulo'], fmt(bg_color=FAIXAS[c]['claro'], bold=True, **borda))
        resumo.write_formula(r, 2, '=COUNTIF({},B{})'.format(coluna('H'), r + 1), f_int, contagem[c])
        resumo.write_formula(r, 3, '=IF(C${0}=0,0,C{1}/C${0})'.format(fim + 1, r + 1), f_pct,
                             contagem[c] / float(n) if n else 0)
    resumo.write(fim, 1, 'Total', f_total_t)
    resumo.write_formula(fim, 2, '=SUM(C{}:C{})'.format(primeira + 1, fim), f_total, n)
    resumo.write_formula(fim, 3, '=IF(C{0}=0,0,1)'.format(fim + 1), f_total_p, 1 if n else 0)

    grafico = wb.add_chart({'type': 'bar'})
    grafico.add_series({
        'name': 'Laudos', 'categories': ['Resumo', primeira, 1, fim - 1, 1], 'values': ['Resumo', primeira, 2, fim - 1, 2],
        'points': [{'fill': {'color': FAIXAS[c]['cor']}} for c in ordem], 'gap': 45,
        'data_labels': {'value': True, 'font': {'name': 'Calibri', 'size': 10}}})
    grafico.set_title({'name': 'Laudos por vencimento', 'name_font': {'name': 'Calibri', 'size': 13, 'color': NOITE},
                       'overlay': False})
    grafico.set_legend({'none': True})
    grafico.set_y_axis({'reverse': True, 'line': {'color': LINHA}, 'num_font': {'name': 'Calibri', 'size': 10}})
    grafico.set_x_axis({'visible': False, 'major_gridlines': {'visible': False}})
    grafico.set_chartarea({'border': {'color': LINHA}})
    grafico.set_size({'width': 800, 'height': 360})
    resumo.insert_chart('F5', grafico)

    # Situação x prazo
    grupos = [('Vencidos', ('VENCIDO_ANTIGO', 'VENCIDO')), ('Até 1 mês', ('D5', 'D15', 'M1')),
              ('1 a 6 meses', ('M3', 'M6')), ('Mais de 6 meses', ('OK',)), ('Sem cálculo', ('SEM',))]
    r0 = 25
    resumo.write(r0, 1, 'Por situação do imóvel', f_secao)
    for c in range(2, 8):
        resumo.write(r0, c, '', f_secao)
    cabec = ['Situação', 'Laudos'] + [g[0] for g in grupos]
    posicoes = [1, 2, 3, 4, 5, 6, 7]
    for p, nome in zip(posicoes, cabec):
        resumo.write(r0 + 1, p, nome, f_cab)
    situacoes = OrderedDict()
    for x in sorted(laudos, key=lambda y: y['situacao']):
        situacoes.setdefault(x['situacao'], []).append(x)
    for i, (sit, itens) in enumerate(situacoes.items()):
        r = r0 + 2 + i
        resumo.write_string(r, 1, sit, f_texto)
        # O til evita que *, ? e ~ do texto funcionem como curinga no CONT.SES
        criterio = 'SUBSTITUTE(SUBSTITUTE(SUBSTITUTE($B{0},"~","~~"),"*","~*"),"?","~?")'.format(r + 1)
        resumo.write_formula(r, 2, '=COUNTIFS({},{})'.format(coluna('B'), criterio), f_int, len(itens))
        for p, (_nome, faixas) in zip(posicoes[2:], grupos):
            formula = '+'.join('COUNTIFS({},{},{},"{}")'.format(coluna('B'), criterio, coluna('H'),
                                                              FAIXAS[f]['rotulo']) for f in faixas)
            resumo.write_formula(r, p, '=' + formula, f_int, sum(1 for x in itens if x['faixa'] in faixas))
    resumo.set_landscape()
    resumo.set_paper(9)
    resumo.fit_to_pages(1, 0)

    # ------------------------------ Agenda ------------------------------
    agenda.hide_gridlines(2)
    agenda.set_column(0, 0, 2)
    agenda.set_column(1, 1, 16)
    agenda.set_column(2, 2, 12)
    agenda.set_column(3, 3, 22)
    agenda.set_column(4, 4, 3)
    agenda.merge_range('A1:R1', 'Agenda de vencimentos', f_titulo)
    agenda.merge_range('A2:R2', 'Quantos laudos vencem em cada um dos próximos 24 meses', f_sub)
    agenda.set_row(0, 32)
    for c, nome in enumerate(('Mês', 'Laudos', 'Valor de tabela')):
        agenda.write(3, 1 + c, nome, f_cab)
    f_mes = fmt(num_format='mmm/yyyy', align='center', **borda)
    for i in range(24):
        r = 4 + i
        ini = hoje.replace(day=1) + relativedelta(months=i)
        prox = ini + relativedelta(months=1)
        do_mes = [x for x in laudos if x['vencimento'] and ini <= x['vencimento'] < prox and x['dias'] >= 0]
        agenda.write_formula(r, 1, '=EDATE(DATE(YEAR(DataBase),MONTH(DataBase),1),{})'.format(i), f_mes,
                             (ini - date(1899, 12, 30)).days)
        cond = '{0},">="&MAX(B{1},DataBase),{0},"<"&EDATE(B{1},1)'.format(coluna('F'), r + 1)
        agenda.write_formula(r, 2, '=COUNTIFS({})'.format(cond), f_int, len(do_mes))
        agenda.write_formula(r, 3, '=SUMIFS({},{})'.format(coluna('D'), cond), f_moeda,
                             float(sum((x['valor'] for x in do_mes), Decimal('0'))))
    agenda.write(28, 1, 'Total', f_total_t)
    agenda.write_formula(28, 2, '=SUM(C5:C28)', f_total,
                         sum(1 for x in laudos if x['vencimento'] and x['dias'] >= 0 and
                             x['vencimento'] < hoje.replace(day=1) + relativedelta(months=24)))
    agenda.write_formula(28, 3, '=SUM(D5:D28)', fmt(bold=True, num_format='R$ #,##0.00', bg_color='#EEF1FB', **borda),
                         float(sum((x['valor'] for x in laudos if x['vencimento'] and x['dias'] >= 0 and
                                    x['vencimento'] < hoje.replace(day=1) + relativedelta(months=24)), Decimal('0'))))
    colunas_mes = wb.add_chart({'type': 'column'})
    colunas_mes.add_series({'name': 'Laudos', 'categories': ['Agenda', 4, 1, 27, 1], 'values': ['Agenda', 4, 2, 27, 2],
                            'fill': {'color': '#3b5bdb'}, 'gap': 40,
                            'data_labels': {'value': True, 'num_format': '#,##0;;', 'font': {'size': 9}}})
    colunas_mes.set_title({'name': 'Laudos que vencem por mês',
                           'name_font': {'name': 'Calibri', 'size': 13, 'color': NOITE}})
    colunas_mes.set_legend({'none': True})
    colunas_mes.set_y_axis({'visible': False, 'major_gridlines': {'visible': False}})
    colunas_mes.set_x_axis({'num_format': 'mmm/yy', 'text_axis': True, 'num_font': {'rotation': -45, 'size': 9},
                            'line': {'color': LINHA}})
    colunas_mes.set_chartarea({'border': {'color': LINHA}})
    colunas_mes.set_size({'width': 860, 'height': 380})
    agenda.insert_chart('F4', colunas_mes)
    agenda.set_landscape()
    agenda.set_paper(9)
    agenda.fit_to_pages(1, 1)

    resumo.activate()
    wb.close()
    saida.seek(0)
    return saida
