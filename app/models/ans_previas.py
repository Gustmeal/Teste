"""
Model: app/models/ans_previas.py
Prévias ANS Glosas — somente leitura da tabela
BDDASHBOARDBI.BDG.MOV_TB059_PREVIAS_ANS_GLOSA_FATURAMENTO
Compatível com Python 3.9 e 3.12.
"""

from datetime import datetime, date
from decimal import Decimal

from sqlalchemy import text

from app import db

TB_PREVIAS = 'BDDASHBOARDBI.BDG.MOV_TB059_PREVIAS_ANS_GLOSA_FATURAMENTO'

# Ordem das colunas exatamente como na tabela
COLUNAS = (
    'DT_APURACAO', 'nrOcorrencia', 'NR_CONTRATO', 'itemServico', 'GRUPO', 'NO_GRUPO',
    'PRAZO_GRUPO', 'DT_ABERTURA', 'QTDE_DIAS', 'DT_EFETIVACAO', 'DT_ANDAMENTO',
    'DT_JUSTIFICATIVA', 'DT_DEFERIDO', 'NO_PRAZO', 'ADVERTENCIA', 'DT_ADVERTENCIA',
    'REINCIDENCIA', 'DT_REINCIDENCIA', 'REITERACAO', 'DT_REITERACAO',
    'DSC_JUSTIFICATIVA', 'PREVIA', 'DT_JUSTIFICATIVA_ULT',
)

# Cabeçalhos exibidos na tela / Excel (rótulo, coluna)
CABECALHOS = (
    ('Apuração', 'DT_APURACAO'), ('Ocorrência', 'nrOcorrencia'), ('Contrato', 'NR_CONTRATO'),
    ('Item de serviço', 'itemServico'), ('Grupo', 'GRUPO'), ('Nome do grupo', 'NO_GRUPO'),
    ('Prazo do grupo', 'PRAZO_GRUPO'), ('Abertura', 'DT_ABERTURA'), ('Qtde dias', 'QTDE_DIAS'),
    ('Efetivação', 'DT_EFETIVACAO'), ('Andamento', 'DT_ANDAMENTO'),
    ('Justificativa', 'DT_JUSTIFICATIVA'), ('Deferido', 'DT_DEFERIDO'), ('No prazo', 'NO_PRAZO'),
    ('Advertência', 'ADVERTENCIA'), ('Dt advertência', 'DT_ADVERTENCIA'),
    ('Reincidência', 'REINCIDENCIA'), ('Dt reincidência', 'DT_REINCIDENCIA'),
    ('Reiteração', 'REITERACAO'), ('Dt reiteração', 'DT_REITERACAO'),
    ('Descrição da justificativa', 'DSC_JUSTIFICATIVA'), ('Prévia', 'PREVIA'),
    ('Última justificativa', 'DT_JUSTIFICATIVA_ULT'),
)

CAMPOS_SIM_NAO = ('NO_PRAZO', 'ADVERTENCIA', 'REINCIDENCIA', 'REITERACAO')

SELECT_COLUNAS = ', '.join('[{}]'.format(c) for c in COLUNAS)


def _mapa(row):
    return row._mapping if hasattr(row, '_mapping') else row


def _formatar(coluna, valor):
    """Valor do banco -> texto para exibição."""
    if valor is None:
        return ''
    if coluna in CAMPOS_SIM_NAO:
        if str(valor) == '1':
            return 'Sim'
        if str(valor) == '0':
            return 'Não'
    if isinstance(valor, datetime):
        return valor.strftime('%d/%m/%Y')
    if isinstance(valor, date):
        return valor.strftime('%d/%m/%Y')
    if isinstance(valor, Decimal):
        return str(int(valor)) if valor == valor.to_integral_value() else format(valor, 'f')
    return str(valor).strip()


def _int(valor):
    try:
        if valor is None or str(valor).strip() == '':
            return None
        return int(valor)
    except (TypeError, ValueError):
        return None


class AnsPrevias(object):

    # ==================================================================
    # DATAS / OPÇÕES DE FILTRO
    # ==================================================================

    @staticmethod
    def obter_datas():
        rows = db.session.execute(text(
            'SELECT DISTINCT DT_APURACAO FROM ' + TB_PREVIAS +
            ' WHERE DT_APURACAO IS NOT NULL ORDER BY DT_APURACAO DESC'
        )).fetchall()
        return [r[0] for r in rows if r[0]]

    @staticmethod
    def obter_opcoes(dt_apuracao):
        grupos = db.session.execute(text(
            'SELECT GRUPO, MAX(NO_GRUPO) AS NO_GRUPO, COUNT(*) AS QTDE FROM ' + TB_PREVIAS +
            ' WHERE DT_APURACAO = :dt AND GRUPO IS NOT NULL GROUP BY GRUPO ORDER BY GRUPO'
        ), {'dt': dt_apuracao}).fetchall()

        previas = db.session.execute(text(
            'SELECT UPPER(LTRIM(RTRIM(CAST(PREVIA AS VARCHAR(50))))) AS PREVIA, COUNT(*) AS QTDE FROM ' + TB_PREVIAS +
            ' WHERE DT_APURACAO = :dt GROUP BY UPPER(LTRIM(RTRIM(CAST(PREVIA AS VARCHAR(50))))) ORDER BY 1'
        ), {'dt': dt_apuracao}).fetchall()

        return {
            'grupos': [{'valor': g[0], 'rotulo': 'Grupo {} - {}'.format(g[0], g[1]) if g[1] else 'Grupo {}'.format(g[0]),
                        'qtde': g[2]} for g in grupos],
            'previas': [{'valor': '' if p[0] is None else str(p[0]),
                         'rotulo': '(vazio)' if p[0] is None else _formatar('PREVIA', p[0]),
                         'qtde': p[1]} for p in previas],
        }

    # ==================================================================
    # FILTROS
    # ==================================================================

    @staticmethod
    def ler_filtros(args):
        return {
            'grupo': _int(args.get('grupo')),
            'previa': (args.get('previa') or '').strip()[:50] or None,
            'nr_ocorrencia': _int(args.get('nr_ocorrencia')),
            'nr_contrato': (args.get('nr_contrato') or '').strip()[:50] or None,
            'no_prazo': (args.get('no_prazo') or '').strip() if (args.get('no_prazo') or '').strip() in ('0', '1') else None,
        }

    @staticmethod
    def _where(dt_apuracao, f):
        condicoes = ['DT_APURACAO = :dt']
        params = {'dt': dt_apuracao}
        if f.get('grupo') is not None:
            condicoes.append('GRUPO = :grupo')
            params['grupo'] = f['grupo']
        if f.get('previa'):
            condicoes.append('UPPER(LTRIM(RTRIM(CAST(PREVIA AS VARCHAR(50))))) = :previa')
            params['previa'] = f['previa'].strip().upper()
        if f.get('nr_ocorrencia') is not None:
            condicoes.append('nrOcorrencia = :nr')
            params['nr'] = f['nr_ocorrencia']
        if f.get('nr_contrato'):
            condicoes.append('CAST(NR_CONTRATO AS VARCHAR(50)) LIKE :contrato')
            params['contrato'] = '%' + f['nr_contrato'] + '%'
        if f.get('no_prazo') is not None:
            condicoes.append('NO_PRAZO = :no_prazo')
            params['no_prazo'] = int(f['no_prazo'])
        return ' AND '.join(condicoes), params

    # ==================================================================
    # LISTAGEM (todas as colunas da TB059)
    # ==================================================================

    @staticmethod
    def listar(dt_apuracao, filtros):
        where, params = AnsPrevias._where(dt_apuracao, filtros)
        rows = db.session.execute(text(
            'SELECT ' + SELECT_COLUNAS + ' FROM ' + TB_PREVIAS + ' WHERE ' + where +
            ' ORDER BY GRUPO, nrOcorrencia'
        ), params).fetchall()

        registros = []
        for r in rows:
            m = _mapa(r)
            registros.append({c: _formatar(c, m[c]) for c in COLUNAS})
        return registros

    # ==================================================================
    # RESUMO (cards e quadro por grupo) — contado pela coluna PREVIA
    # Os valores (ADVERTIR, REINCIDIR, REITERAR...) vêm do banco:
    # cada valor distinto vira um card e uma coluna do quadro por grupo.
    # ==================================================================

    CORES_PREVIA = ('#e74a3b', '#f6c23e', '#5a5c69', '#36b9cc', '#4e73df', '#1cc88a')
    CHAVE_SEM_PREVIA = '__SEM_PREVIA__'

    @staticmethod
    def resumo(dt_apuracao, filtros):
        where, params = AnsPrevias._where(dt_apuracao, filtros)

        geral = db.session.execute(text(
            'SELECT COUNT(*) AS TOTAL, COUNT(DISTINCT GRUPO) AS GRUPOS FROM ' + TB_PREVIAS + ' WHERE ' + where
        ), params).fetchone()

        # Contagem por GRUPO x PREVIA (PREVIA normalizada: sem espaços e em maiúsculas)
        linhas = db.session.execute(text("""
            SELECT GRUPO,
                   MAX(NO_GRUPO) AS NO_GRUPO,
                   MAX(PRAZO_GRUPO) AS PRAZO,
                   UPPER(LTRIM(RTRIM(CAST(PREVIA AS VARCHAR(50))))) AS PREVIA,
                   COUNT(*) AS QTDE
            FROM """ + TB_PREVIAS + " WHERE " + where + """
            GROUP BY GRUPO, UPPER(LTRIM(RTRIM(CAST(PREVIA AS VARCHAR(50)))))
            ORDER BY GRUPO
        """), params).fetchall()

        totais_previa = {}
        grupos = {}
        for r in linhas:
            m = _mapa(r)
            chave = m['PREVIA'] or AnsPrevias.CHAVE_SEM_PREVIA
            qtde = m['QTDE'] or 0
            totais_previa[chave] = totais_previa.get(chave, 0) + qtde

            g = grupos.setdefault(m['GRUPO'], {
                'grupo': m['GRUPO'],
                'no_grupo': m['NO_GRUPO'] or '',
                'prazo': _formatar('PRAZO_GRUPO', m['PRAZO']),
                'total': 0,
                'previas': {},
            })
            g['total'] += qtde
            g['previas'][chave] = g['previas'].get(chave, 0) + qtde
            if not g['no_grupo'] and m['NO_GRUPO']:
                g['no_grupo'] = m['NO_GRUPO']

        # Colunas/cards: valores reais da PREVIA em ordem alfabética; "Sem prévia" por último
        chaves = sorted(k for k in totais_previa if k != AnsPrevias.CHAVE_SEM_PREVIA)
        if AnsPrevias.CHAVE_SEM_PREVIA in totais_previa:
            chaves.append(AnsPrevias.CHAVE_SEM_PREVIA)

        colunas_previa = []
        for i, chave in enumerate(chaves):
            sem = chave == AnsPrevias.CHAVE_SEM_PREVIA
            colunas_previa.append({
                'chave': chave,
                'rotulo': 'Sem prévia' if sem else chave,
                'qtde': totais_previa[chave],
                'cor': '#858796' if sem else AnsPrevias.CORES_PREVIA[i % len(AnsPrevias.CORES_PREVIA)],
            })

        m_geral = _mapa(geral) if geral else None
        return {
            'total': (m_geral['TOTAL'] if m_geral else 0) or 0,
            'grupos': (m_geral['GRUPOS'] if m_geral else 0) or 0,
            'colunas_previa': colunas_previa,
            'por_grupo': [grupos[k] for k in sorted(grupos, key=lambda x: (x is None, x))],
        }
    # ==================================================================
    # COMPARAÇÃO PRÉVIA x APURAÇÃO (TB045)
    # ==================================================================
    # Fonte da prévia:
    #   'tb059' -> prévia GRAVADA (a mesma que esta tela mostra)
    #   'view'  -> MOV_VW008_PREVIA_ANS ao vivo. Ela é montada a partir da
    #              própria TB045 e só calcula a ÚLTIMA apuração; por isso
    #              "na prévia e fora da apuração" é sempre 0 nesse modo.
    # Penalidade da apuração = penalidade DO MÊS (campo = 1 e data da
    # penalidade >= apuração), igual ao Histórico, à TB049 e ao Excel.
    # ==================================================================

    VIEW_PREVIA = 'BDDASHBOARDBI.BDG.MOV_VW008_PREVIA_ANS'
    TB045 = 'BDDASHBOARDBI.BDG.MOV_TB045_ANS_APURACAO'

    # Valor da coluna PREVIA -> nível de penalidade (mesmos códigos do Histórico)
    PREVIA_PARA_NIVEL = {'ADVERTIR': 'ADVERTIDA', 'REINCIDIR': 'REINCIDIDA', 'REITERAR': 'REITERADA'}
    NIVEIS_PENALIDADE = ('ADVERTIDA', 'REINCIDIDA', 'REITERADA')

    CATEGORIAS_COMPARACAO = [
        {'codigo': 'FORA_DA_APURACAO', 'rotulo': 'Na prévia e fora da apuração', 'cor': '#e74a3b',
         'icone': 'fa-unlink',
         'descricao': 'Está na prévia desta data, mas a ocorrência não existe na TB045 nesta data de apuração.'},
        {'codigo': 'PREVIA_SEM_PENALIDADE', 'rotulo': 'Na prévia, sem penalidade na apuração', 'cor': '#f6c23e',
         'icone': 'fa-search-minus',
         'descricao': 'Está nas duas, a prévia indica penalidade e a apuração não tem penalidade do mês.'},
        {'codigo': 'PENALIZADA_FORA_DA_PREVIA', 'rotulo': 'Penalizada e fora da prévia', 'cor': '#fd7e14',
         'icone': 'fa-eye-slash',
         'descricao': 'Tem penalidade do mês na apuração (TB045), mas não aparece na prévia.'},
        {'codigo': 'PENALIDADE_DIFERENTE', 'rotulo': 'Penalidade diferente', 'cor': '#6f42c1',
         'icone': 'fa-random',
         'descricao': 'Está nas duas com penalidade, mas em níveis diferentes (ex.: prévia REITERAR x apuração Reincidida).'},
        {'codigo': 'IGUAL', 'rotulo': 'Iguais', 'cor': '#1cc88a', 'icone': 'fa-check-double',
         'descricao': 'Prévia e apuração indicam a mesma penalidade.'},
    ]

    @staticmethod
    def _data_br(valor):
        if valor is None:
            return ''
        if isinstance(valor, datetime):
            valor = valor.date()
        if isinstance(valor, date):
            return valor.strftime('%d/%m/%Y')
        return str(valor)[:10]

    @staticmethod
    def _norm_previa(valor):
        if valor is None:
            return None
        txt = str(valor).strip().upper()
        return txt or None

    @staticmethod
    def _carregar_previa(dt_apuracao, fonte):
        origem = AnsPrevias.VIEW_PREVIA if fonte == 'view' else TB_PREVIAS
        rows = db.session.execute(text(
            'SELECT nrOcorrencia, MAX(GRUPO) AS GRUPO, MAX(NO_GRUPO) AS NO_GRUPO, '
            'MAX(UPPER(LTRIM(RTRIM(CAST(PREVIA AS VARCHAR(50)))))) AS PREVIA '
            'FROM ' + origem + ' WHERE DT_APURACAO = :dt AND nrOcorrencia IS NOT NULL '
            'GROUP BY nrOcorrencia'
        ), {'dt': dt_apuracao}).fetchall()
        previa = {}
        for r in rows:
            m = _mapa(r)
            previa[int(m['nrOcorrencia'])] = {
                'grupo': m['GRUPO'], 'no_grupo': m['NO_GRUPO'],
                'previa': AnsPrevias._norm_previa(m['PREVIA']),
            }
        return previa

    @staticmethod
    def _carregar_apuracao(dt_apuracao):
        rows = db.session.execute(text("""
            SELECT A.DT_APURACAO, A.nrOcorrencia, A.GRUPO, A.DT_ABERTURA, A.DT_DEFERIDO,
                   A.JUST_ACEITA, A.NO_PRAZO,
                   A.ADVERTENCIA, A.DT_ADVERTENCIA, A.REINCIDENCIA, A.DT_REINCIDENCIA,
                   A.REITERACAO, A.DT_REITERACAO,
                   B.NO_GRUPO, C.itemServico,
                   CASE WHEN J.nrOcorrencia IS NULL THEN 0 ELSE 1 END AS TEM_TB048
            FROM BDDASHBOARDBI.BDG.MOV_TB045_ANS_APURACAO A
            OUTER APPLY (SELECT TOP 1 X.NO_GRUPO FROM BDDASHBOARDBI.BDG.MOV_TB043_ANS_ITENS_FATURAMENTO X
                         WHERE X.GRUPO = A.GRUPO) B
            OUTER APPLY (SELECT TOP 1 O.itemServico FROM BDDASHBOARDBI.BDG.MOV_TB044_ANS_OCORRENCIAS O
                         WHERE O.nrOcorrencia = A.nrOcorrencia) C
            LEFT JOIN BDDASHBOARDBI.BDG.MOV_TB048_ANS_JUSTIFICATIVA_PRESTADORA J
                   ON J.DT_APURACAO = A.DT_APURACAO AND J.nrOcorrencia = A.nrOcorrencia
            WHERE A.DT_APURACAO = :dt
        """), {'dt': dt_apuracao}).fetchall()
        return dict((int(r.nrOcorrencia), r) for r in rows)

    @staticmethod
    def _outras_datas_tb045(nrs, dt_apuracao):
        """nrOcorrencia -> lista de datas (dd/mm/aaaa) em que ela existe na TB045 (fora a data comparada)."""
        from sqlalchemy import bindparam
        resultado = {}
        lista = sorted(set(nrs))
        for ini in range(0, len(lista), 1000):
            sql = text(
                'SELECT nrOcorrencia, DT_APURACAO FROM ' + AnsPrevias.TB045 +
                ' WHERE nrOcorrencia IN :nrs AND DT_APURACAO <> :dt ORDER BY DT_APURACAO'
            ).bindparams(bindparam('nrs', expanding=True))
            for r in db.session.execute(sql, {'nrs': lista[ini:ini + 1000], 'dt': dt_apuracao}).fetchall():
                resultado.setdefault(int(r.nrOcorrencia), []).append(AnsPrevias._data_br(r.DT_APURACAO))
        return resultado

    @staticmethod
    def _motivo_previa_sem_penalidade(row, resumo_grupo):
        from app.models.ans_apuracao import AnsApuracao
        adv, reinc, reit = AnsApuracao._penalidades_mes(row)
        herdada = (row.ADVERTENCIA == 1 and not adv) or (row.REINCIDENCIA == 1 and not reinc) \
            or (row.REITERACAO == 1 and not reit)
        if row.JUST_ACEITA is None:
            return 'Pendente de análise no app (Sim/Não da justificativa).'
        if row.JUST_ACEITA == 1:
            return 'Justificativa aceita no app (a prévia não considera a justificativa).'
        if row.NO_PRAZO == 1:
            return 'Dentro do prazo na apuração.'
        if getattr(row, 'TEM_TB048', 0) == 1:
            return 'Penalidade retirada manualmente (tem retorno da prestadora).'
        if resumo_grupo and not resumo_grupo.get('sera_advertido'):
            return 'Grupo dentro do limite de 10% ({}%) — a prévia não aplica o limite do grupo.'.format(
                resumo_grupo.get('percentual'))
        if herdada:
            return 'Só tem marcação herdada de mês anterior (não conta no mês).'
        if row.ADVERTENCIA is None:
            return 'Penalidade ainda não processada neste grupo.'
        return 'Verificar: fora do prazo e rejeitada, mas sem penalidade do mês.'

    @staticmethod
    def _motivo_penalizada_fora_da_previa(row):
        item = (row.itemServico or '').strip()
        if row.GRUPO == 4:
            return 'Grupo 4 — a prévia exclui este grupo.'
        if item.upper() == 'AVERB DISTRATO':
            return 'Item "Averb Distrato" — a prévia exclui.'
        if item.upper().startswith('CND') and row.DT_ABERTURA and row.DT_DEFERIDO:
            try:
                if (row.DT_DEFERIDO - row.DT_ABERTURA).days <= 7:
                    return 'CND deferida em até 7 dias — a prévia marca RETIRAR e exclui.'
            except TypeError:
                pass
        if row.DT_ABERTURA and row.DT_DEFERIDO and row.DT_ABERTURA == row.DT_DEFERIDO:
            return 'Abertura igual ao deferido — a prévia exclui.'
        if row.NO_PRAZO == 1:
            return 'Dentro do prazo pelo NO_PRAZO atual — a prévia não marca quem está no prazo.'
        return ('Prévia gravada antes da análise/processamento, ou excluída por filtro da view '
                '(estado 2 no SISPAG ou lista fixa de ocorrências).')

    @staticmethod
    def comparar_com_apuracao(dt_apuracao, fonte='tb059'):
        """
        Compara a prévia (TB059 ou view) com a apuração (TB045) da mesma data.
        Retorna: categorias (com qtde), itens, avisos e totais — tudo pronto para a tela.
        """
        from app.models.ans_apuracao import AnsApuracao

        fonte = 'view' if fonte == 'view' else 'tb059'
        avisos = []

        if fonte == 'view':
            ult = db.session.execute(text('SELECT MAX(DT_APURACAO) FROM ' + AnsPrevias.TB045)).scalar()
            if ult is not None and AnsPrevias._data_br(ult) != AnsPrevias._data_br(
                    datetime.strptime(str(dt_apuracao)[:10], '%Y-%m-%d').date()):
                avisos.append('A view MOV_VW008_PREVIA_ANS só calcula a última apuração ({}). '
                              'Para {} use a prévia gravada.'.format(
                                  AnsPrevias._data_br(ult),
                                  AnsPrevias._data_br(datetime.strptime(str(dt_apuracao)[:10], '%Y-%m-%d').date())))
            avisos.append('A view é montada a partir da própria TB045, por isso "na prévia e fora da apuração" '
                          'sempre dá 0 nesse modo.')

        previa = AnsPrevias._carregar_previa(dt_apuracao, fonte)
        apuracao = AnsPrevias._carregar_apuracao(dt_apuracao)

        # Status do mês de cada ocorrência da apuração (mesma regra do Histórico)
        status_apuracao = dict((nr, AnsApuracao._classificar_mes(r)) for nr, r in apuracao.items())

        # Limite de 10% por grupo (mesmo cálculo da tela ANS Glosas)
        resumos = {}
        for g in set(r.GRUPO for r in apuracao.values() if r.GRUPO is not None):
            try:
                resumos[g] = AnsApuracao.calcular_resumo_advertencia(dt_apuracao, g)
            except Exception:
                resumos[g] = None

        fora = [nr for nr, p in previa.items() if nr not in apuracao]
        outras_datas = AnsPrevias._outras_datas_tb045(fora, dt_apuracao) if fora else {}

        itens = []
        todos = set(previa.keys()) | set(nr for nr, st in status_apuracao.items() if st in AnsPrevias.NIVEIS_PENALIDADE)
        for nr in sorted(todos):
            p = previa.get(nr)
            row = apuracao.get(nr)
            st = status_apuracao.get(nr)
            nivel_previa = AnsPrevias.PREVIA_PARA_NIVEL.get(p['previa']) if p else None
            nivel_apur = st if st in AnsPrevias.NIVEIS_PENALIDADE else None

            if p and row is None:
                categoria = 'FORA_DA_APURACAO'
                datas = outras_datas.get(nr, [])
                motivo = ('Existe na TB045 em: ' + ', '.join(datas[-6:]) + (' …' if len(datas) > 6 else '')) \
                    if datas else 'Não existe na TB045 em nenhuma data de apuração.'
            elif p and nivel_previa and not nivel_apur:
                categoria = 'PREVIA_SEM_PENALIDADE'
                motivo = AnsPrevias._motivo_previa_sem_penalidade(row, resumos.get(row.GRUPO))
            elif nivel_apur and (not p or not nivel_previa):
                categoria = 'PENALIZADA_FORA_DA_PREVIA'
                motivo = AnsPrevias._motivo_penalizada_fora_da_previa(row)
                if p and p['previa']:
                    motivo = 'Prévia "{}" não é penalidade. '.format(p['previa']) + motivo
            elif nivel_apur and nivel_previa and nivel_apur != nivel_previa:
                categoria = 'PENALIDADE_DIFERENTE'
                motivo = ('Mês anterior diferente: a prévia compara com o painel (TB047) e o app com a apuração '
                          'anterior da TB045; a rotina também regrava DT_ADVERTENCIA/DT_REINCIDENCIA com a 1ª data.')
            elif nivel_apur and nivel_previa:
                categoria = 'IGUAL'
                motivo = ''
            else:
                # Na prévia com valor que não é penalidade e sem penalidade na apuração: não é divergência
                continue

            itens.append({
                'nr_ocorrencia': nr,
                'categoria': categoria,
                'grupo': (row.GRUPO if row is not None else (p or {}).get('grupo')),
                'no_grupo': (row.NO_GRUPO if row is not None else None) or (p or {}).get('no_grupo') or '',
                'previa': (p or {}).get('previa'),
                'nivel_previa': nivel_previa,
                'status_apuracao': st if row is not None else 'NAO_ESTA',
                'just_aceita': None if row is None or row.JUST_ACEITA is None else ('Sim' if row.JUST_ACEITA == 1 else 'Não'),
                'no_prazo': None if row is None or row.NO_PRAZO is None else ('Sim' if row.NO_PRAZO == 1 else 'Não'),
                'motivo': motivo,
            })

        contagem = dict((c['codigo'], 0) for c in AnsPrevias.CATEGORIAS_COMPARACAO)
        for it in itens:
            contagem[it['categoria']] += 1
        categorias = [dict(c, qtde=contagem[c['codigo']]) for c in AnsPrevias.CATEGORIAS_COMPARACAO]

        legenda_apuracao = list(AnsApuracao.LEGENDA_HISTORICO) + [
            {'codigo': 'NAO_ESTA', 'rotulo': 'Não está na apuração', 'sigla': '×', 'cor': '#858796',
             'icone': 'fa-unlink', 'descricao': 'A ocorrência não existe na TB045 nesta data.'}]

        return {
            'dt_apuracao': str(dt_apuracao)[:10],
            'dt_apuracao_br': AnsPrevias._data_br(datetime.strptime(str(dt_apuracao)[:10], '%Y-%m-%d').date()),
            'fonte': fonte,
            'fonte_rotulo': 'View MOV_VW008_PREVIA_ANS (ao vivo)' if fonte == 'view' else 'Prévia gravada (TB059 — a da tela Prévias ANS Glosas)',
            'qtde_previa': len(previa),
            'qtde_apuracao': len(apuracao),
            'qtde_penalizadas_apuracao': sum(1 for s in status_apuracao.values() if s in AnsPrevias.NIVEIS_PENALIDADE),
            'categorias': categorias,
            'legenda_apuracao': legenda_apuracao,
            'mapa_previa': AnsPrevias.PREVIA_PARA_NIVEL,
            'itens': itens,
            'avisos': avisos,
        }
