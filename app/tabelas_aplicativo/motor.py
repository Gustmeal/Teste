# -*- coding: utf-8 -*-
"""
Motor das páginas de tabelas por aplicativo. Junta três fontes:

  1) DOC do aplicativo   -> explicação, categoria e ordem do processo;
  2) código do aplicativo -> onde cada tabela é usada e se falta explicar alguma;
  3) SQL Server          -> colunas, tipos, chaves, linhas e datas, ao vivo.

Só consulta o catálogo do banco (sys.*); não lê o conteúdo das tabelas.

Compatível com Python 3.9 e 3.12.
"""

import ast
import logging
import os
import re
import threading
import time
from collections import OrderedDict
from datetime import datetime

from app import db
from app.utils.modelagem_dados import (_executar_em_lotes, _info_banco, _ler_estrutura_banco,
                                       _tipo_sql)

logger = logging.getLogger(__name__)

SCHEMA_PADRAO = 'BDG'
TTL_ESTRUTURA_SEG = 5 * 60

CATEGORIAS = OrderedDict([
    ('ENTRADA', {'nome': 'Entrada de dados', 'icone': 'fa-sign-in-alt',
                 'descricao': 'Chegam prontas de outros sistemas ou cargas. O aplicativo só lê.'}),
    ('CADASTRO', {'nome': 'Cadastro', 'icone': 'fa-keyboard',
                  'descricao': 'Dados digitados ou importados pelas telas do aplicativo.'}),
    ('PARAMETRO', {'nome': 'Parâmetros', 'icone': 'fa-sliders-h',
                   'descricao': 'Regras, percentuais e listas que orientam o cálculo.'}),
    ('TRANSICAO', {'nome': 'Transição', 'icone': 'fa-exchange-alt',
                   'descricao': 'Existem sempre no banco, mas são esvaziadas e refeitas a cada execução.'}),
    ('TEMP', {'nome': 'Temporárias', 'icone': 'fa-hourglass-half',
              'descricao': 'Nomes com #. São criadas no meio da etapa e somem quando ela termina.'}),
    ('VIEW', {'nome': 'Views', 'icone': 'fa-calculator',
              'descricao': 'Consultas calculadas pelo SQL Server na hora. Não guardam linhas próprias.'}),
    ('RESULTADO', {'nome': 'Resultado', 'icone': 'fa-flag-checkered',
                   'descricao': 'O que o processo entrega e as telas e relatórios mostram.'}),
    ('APOIO', {'nome': 'Apoio', 'icone': 'fa-life-ring',
               'descricao': 'Tabelas de outras partes do portal ou de uso pontual.'}),
])

# Colunas do mapa "O caminho do dado" (coluna sem nenhuma tabela não aparece)
COLUNAS_MAPA = (('ENTRADA',), ('CADASTRO', 'PARAMETRO'), ('TRANSICAO', 'TEMP', 'VIEW'), ('RESULTADO', 'APOIO'))

OPERACOES = {
    'grava': 'Grava', 'atualiza': 'Atualiza', 'apaga': 'Apaga linhas', 'esvazia': 'Esvazia',
}

# Tabelas do BDG/DEV e as de outro banco escritas por extenso, ex.: [OUTRO_BANCO].[dbo].[tblX]
_RE_TABELA = re.compile(r'(?:\[?\b(?:BDG|DEV)\]?|\[?\b\w+\]?\s*\.\s*\[?(?:dbo|SISJUD)\]?)'
                        r'\s*\.\s*\[?([A-Za-z]\w*)\]?', re.IGNORECASE)
# Nome completo passado sozinho, ex.: _carregar_param('PAR_TB028_FUNDOS_INVESTIMENTOS', ...)
_RE_NOME_SOZINHO = re.compile(r'^[A-Z]{3}(?:_[A-Z]+)*_(?:TB|VW)\d{3,4}_\w+$')
_RE_TEMP_CRIADA = re.compile(r'(?:\bINTO|\bCREATE\s+TABLE)\s+(#{1,2}[A-Za-z]\w+)', re.IGNORECASE)
_RE_COMENTARIO_SQL = re.compile(r'--[^\n]*')

_lock = threading.Lock()
_cache_codigo = {}
_cache_estrutura = {}


# =====================================================================
# 2) Código do aplicativo
# =====================================================================

def _raiz_projeto():
    return os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _classes_dos_models():
    """{'NomeDaClasse': 'NOME_DA_TABELA'} dos models que o portal carregou."""
    classes = {}
    for mapper in db.Model.registry.mappers:
        tabela = getattr(mapper, 'local_table', None)
        if tabela is not None and hasattr(tabela, 'name'):
            classes[mapper.class_.__name__] = tabela.name
    return classes


def _classes_do_arquivo(arvore):
    """O mesmo, lido do código: alguns models só são carregados quando a tela é aberta."""
    classes = {}
    for no in arvore.body:
        if isinstance(no, ast.ClassDef):
            for sub in no.body:
                if (isinstance(sub, ast.Assign) and getattr(sub.targets[0], 'id', '') == '__tablename__'
                        and isinstance(sub.value, ast.Constant)):
                    classes[no.name] = sub.value.value
    return classes


def _ids_docstrings(arvore):
    ids = set()
    for no in ast.walk(arvore):
        if isinstance(no, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and no.body:
            primeiro = no.body[0]
            if isinstance(primeiro, ast.Expr) and isinstance(primeiro.value, ast.Constant):
                ids.add(id(primeiro.value))
    return ids


def _funcoes_do_arquivo(arvore):
    """Funções de primeiro nível e métodos de classe (as internas ficam na função de fora)."""
    for no in arvore.body:
        if isinstance(no, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield no
        elif isinstance(no, ast.ClassDef):
            for sub in no.body:
                if isinstance(sub, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    yield sub


def _funcoes_das_rotas(arvore, prefixos):
    """Funções cujas rotas começam pelos prefixos, mais as funções do arquivo que elas chamam.
    Serve para arquivos com vários subaplicativos (ex.: sumov_routes.py)."""
    topo = OrderedDict((no.name, no) for no in arvore.body
                       if isinstance(no, (ast.FunctionDef, ast.AsyncFunctionDef)))

    def _pertence(funcao):
        for d in funcao.decorator_list:
            if not (isinstance(d, ast.Call) and getattr(d.func, 'attr', '') == 'route' and d.args):
                continue
            rota = getattr(d.args[0], 'value', '')
            if any(rota == p or str(rota).startswith(p + '/') for p in prefixos):
                return True
        return False

    escolhidas = set(nome for nome, no in topo.items() if _pertence(no))
    fila = list(escolhidas)
    while fila:
        for no in ast.walk(topo[fila.pop()]):
            if isinstance(no, ast.Name) and no.id in topo and no.id not in escolhidas:
                escolhidas.add(no.id)
                fila.append(no.id)
    return [no for nome, no in topo.items() if nome in escolhidas]


def _constantes_com_tabelas(arvore, classes):
    """Constantes do módulo que citam tabelas, ex.: TB_ITENS = '[BDG].[COR_TB030_FCO_ITENS]'.
    Dicionários, models e constantes montadas a partir de outras também entram, e ainda
    as declaradas dentro de uma classe (usadas como Classe.CONSTANTE)."""
    constantes = {}
    corpo = []
    for no in arvore.body:
        corpo.append(no)
        if isinstance(no, ast.ClassDef):
            corpo.extend(no.body)
    for no in corpo:
        if not isinstance(no, ast.Assign):
            continue
        nomes = []
        for sub in ast.walk(no.value):
            if isinstance(sub, ast.Constant) and isinstance(sub.value, str):
                nomes.extend(m.group(1) for m in _RE_TABELA.finditer(sub.value))
                if _RE_NOME_SOZINHO.match(sub.value):
                    nomes.append(sub.value)
            elif isinstance(sub, ast.Name):
                nomes.extend(constantes.get(sub.id, []))
                if sub.id in classes:
                    nomes.append(classes[sub.id])
        if nomes:
            for alvo in no.targets:
                if isinstance(alvo, ast.Name):
                    constantes[alvo.id] = nomes
    return constantes


def _varrer_codigo(doc):
    """
    Procura nos arquivos do aplicativo as tabelas citadas em SQL, os models usados
    e as temporárias criadas. Devolve {NOME_MAIUSCULO: {'nome', 'usos': [...]}}.
    """
    raiz = _raiz_projeto()
    caminhos = [(rel, os.path.join(raiz, *rel.split('/'))) for rel in doc['arquivos']]
    assinatura = tuple(os.path.getmtime(c) if os.path.exists(c) else 0 for _, c in caminhos)
    guardado = _cache_codigo.get(doc['chave'])
    if guardado and guardado[0] == assinatura:
        return guardado[1]

    classes = _classes_dos_models()
    achados = {}

    def _anotar(nome, arquivo, funcao):
        reg = achados.setdefault(nome.upper(), {'nome': nome, 'usos': []})
        uso = {'arquivo': arquivo, 'funcao': funcao}
        if uso not in reg['usos']:
            reg['usos'].append(uso)

    lidos, arvores = [], []
    for relativo, caminho in caminhos:
        try:
            with open(caminho, 'r', encoding='utf-8') as arq:
                arvore = ast.parse(arq.read())
        except Exception as erro:
            logger.warning('Tabelas do aplicativo: não foi possível ler %s: %s', relativo, erro)
            continue
        classes.update(_classes_do_arquivo(arvore))
        lidos.append((relativo, arvore))
    for relativo, arvore in lidos:
        arvores.append((relativo, arvore, _constantes_com_tabelas(arvore, classes)))

    # Constantes públicas de um arquivo podem ser importadas por outro (ex.: FUNDOS)
    publicas = {}
    for _rel, _arv, locais in arvores:
        publicas.update((n, t) for n, t in locais.items() if not n.startswith('_'))

    for relativo, arvore, locais in arvores:
        docstrings = _ids_docstrings(arvore)
        constantes = dict(publicas, **locais)
        prefixos = doc.get('rotas', {}).get(relativo)
        funcoes = _funcoes_das_rotas(arvore, prefixos) if prefixos else _funcoes_do_arquivo(arvore)
        for funcao in funcoes:
            for no in ast.walk(funcao):
                if isinstance(no, ast.Name) and no.id in classes:
                    _anotar(classes[no.id], relativo, funcao.name)
                elif isinstance(no, ast.Name) and no.id in constantes:
                    for nome in constantes[no.id]:
                        _anotar(nome, relativo, funcao.name)
                elif isinstance(no, ast.Attribute) and no.attr in constantes and isinstance(no.value, ast.Name):
                    for nome in constantes[no.attr]:
                        _anotar(nome, relativo, funcao.name)
                elif isinstance(no, ast.Constant) and isinstance(no.value, str) and id(no) not in docstrings:
                    sql = _RE_COMENTARIO_SQL.sub('', no.value)
                    for m in _RE_TABELA.finditer(sql):
                        _anotar(m.group(1), relativo, funcao.name)
                    if _RE_NOME_SOZINHO.match(no.value):
                        _anotar(no.value, relativo, funcao.name)
                    for m in _RE_TEMP_CRIADA.finditer(sql):
                        _anotar(m.group(1), relativo, funcao.name)

        # Citada só na configuração do arquivo, sem função que a use diretamente
        for nomes in ({} if prefixos else locais).values():
            for nome in nomes:
                if nome.upper() not in achados:
                    _anotar(nome, relativo, None)

    _cache_codigo[doc['chave']] = (assinatura, achados)
    return achados


# =====================================================================
# Montagem da página
# =====================================================================

def _nome_curto(nome):
    """COR_TB012_BALANCETE -> COR_TB012; COR_DEM_TB001_CODIGOS -> COR_DEM_TB001."""
    m = re.match(r'\w*?(?:TB|VW)\d+', nome)
    return m.group(0) if m else nome


def _ancora(nome):
    return 't-' + re.sub(r'[^A-Za-z0-9_]', 'x', nome)


def montar_pagina(doc):
    """Tudo o que o template precisa, já cruzado (sem consultar o banco)."""
    codigo = _varrer_codigo(doc)
    tabelas = OrderedDict()

    for t in doc['tabelas']:
        partes = [t.get('banco'), t.get('schema', SCHEMA_PADRAO), t['nome']]
        tabelas[t['nome']] = dict(t, temporaria=False, nome_completo='.'.join(p for p in partes if p))
    for t in doc['temporarias']:
        tabelas[t['nome']] = dict(t, temporaria=True, categoria='TEMP', nome_completo=t['nome'])

    for nome, t in tabelas.items():
        t['ancora'] = _ancora(nome)
        t['curto'] = t.get('curto') or _nome_curto(nome)
        t['etapas'] = []
        t['usos'] = codigo.get(nome.upper(), {}).get('usos', [])
        t['busca'] = ' '.join([t['nome'], t['titulo'], t['guarda'], t['uso']]).lower()

    def _chip(nome, operacao=None):
        t = tabelas[nome]
        return {'nome': nome, 'titulo': t['titulo'], 'categoria': t['categoria'], 'ancora': t['ancora'], 'curto': t['curto'],
                'operacao': operacao, 'rotulo_operacao': OPERACOES.get(operacao, '')}

    processos = []
    for p in doc['processos']:
        etapas = []
        for numero, e in enumerate(p['etapas'], 1):
            for nome in OrderedDict.fromkeys(e.get('le', []) + e.get('temp', [])
                                             + [g[0] for g in e.get('grava', [])]):
                tabelas[nome]['etapas'].append({'processo': p['id'], 'nome_processo': p['nome'],
                                                'numero': numero, 'titulo': e['titulo']})
            etapas.append({
                'numero': numero, 'titulo': e['titulo'], 'texto': e['texto'], 'funcao': e.get('funcao'),
                'le': [_chip(n) for n in e.get('le', [])],
                'temp': [_chip(n) for n in e.get('temp', [])],
                'grava': [_chip(n, op) for n, op in e.get('grava', [])],
            })
        processos.append(dict(p, etapas=etapas))

    categorias = []
    for chave, cat in CATEGORIAS.items():
        itens = [t for t in tabelas.values() if t['categoria'] == chave]
        if itens:
            descricao = doc.get('descricoes', {}).get(chave, cat['descricao'])
            categorias.append(dict(cat, chave=chave, tabelas=itens, total=len(itens), descricao=descricao))

    por_chave = dict((c['chave'], c) for c in categorias)
    colunas_mapa = [[por_chave[c] for c in coluna if c in por_chave] for coluna in COLUNAS_MAPA]

    documentadas = set(n.upper() for n in tabelas)
    return {
        'categorias': categorias,
        'colunas_mapa': [coluna for coluna in colunas_mapa if coluna],
        'processos': processos,
        'total_fixas': len(doc['tabelas']),
        'total_views': sum(1 for t in doc['tabelas'] if t['categoria'] == 'VIEW'),
        'total_temporarias': len(doc['temporarias']),
        'conferencia': {
            'citadas': len(codigo),
            'sem_explicacao': sorted(r['nome'] for n, r in codigo.items() if n not in documentadas),
            'arquivos': len(doc['arquivos']),
        },
    }


# =====================================================================
# 3) Estrutura ao vivo no SQL Server
# =====================================================================

def _data(valor):
    return valor.strftime('%d/%m/%Y') if valor else None


def _ler_linhas_e_datas(conn, ids, prefixo=''):
    """Linhas (contagem do catálogo) e datas de criação/alteração. É um complemento:
    se o usuário do banco não enxergar, a página continua com as colunas."""
    try:
        linhas = _executar_em_lotes(conn, """
            SELECT o.object_id AS OBJECT_ID, o.create_date AS CRIADA, o.modify_date AS ALTERADA,
                   (SELECT SUM(p.rows) FROM {p}sys.partitions p
                     WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)) AS LINHAS
              FROM {p}sys.objects o
             WHERE o.object_id IN :ids
        """.format(p=prefixo), 'ids', ids)
        return dict((int(r['OBJECT_ID']), r) for r in linhas)
    except Exception as erro:
        logger.warning('Tabelas do aplicativo: linhas/datas indisponíveis: %s', erro)
        return {}


def _ler_grupo(conn, itens, banco, banco_externo=None):
    """Estrutura das tabelas de um mesmo banco: {nome: {...}}. banco_externo=None é o banco do portal."""
    # (SCHEMA, NOME) em maiúsculas -> nome usado na documentação
    pedidas = dict(((t.get('schema', SCHEMA_PADRAO).upper(), t['nome'].upper()), t['nome']) for t in itens)
    prefixo = '[{}].'.format(banco_externo.replace(']', ']]')) if banco_externo else ''

    dados = _ler_estrutura_banco(conn, prefixo, sorted(set(t['nome'] for t in itens)))
    por_id = {}
    for o in dados['objetos']:
        nome = pedidas.get((o['SCHEMA_NOME'].upper(), o['NOME'].upper()))
        if nome:
            por_id[int(o['OBJECT_ID'])] = (nome, (o['TIPO'] or '').strip())
    extras = _ler_linhas_e_datas(conn, sorted(por_id), prefixo) if por_id else {}

    chaves = set((int(k['OBJECT_ID']), k['COLUNA']) for k in dados['chaves']
                 if (k['TIPO'] or '').strip() == 'PK')

    tabelas = _nao_localizadas(itens, banco_externo)
    for id_obj, (nome, tipo) in por_id.items():
        extra = extras.get(id_obj) or {}
        eh_view = tipo == 'V'
        linhas = extra.get('LINHAS')
        tabelas[nome] = {
            'existe': True,
            'tipo': 'View' if eh_view else 'Tabela',
            'linhas': None if eh_view or linhas is None else int(linhas),
            'criada_em': _data(extra.get('CRIADA')),
            'alterada_em': _data(extra.get('ALTERADA')),
            'colunas': [],
            'fontes': [],
        }
    # Tabelas que cada view consulta (direto do catálogo do SQL Server)
    for d in dados.get('deps', []):
        alvo = por_id.get(int(d['OBJECT_ID']))
        if not alvo:
            continue
        schema = (d['SCHEMA_NOME'] or SCHEMA_PADRAO).upper()
        # 'nome' preenchido = tabela explicada nesta página (vira botão)
        fonte = {'nome': None if d['BANCO'] and d['BANCO'].upper() != banco.upper()
                 else pedidas.get((schema, d['NOME'].upper())),
                 'completo': '.'.join(p for p in (d['BANCO'], d['SCHEMA_NOME'], d['NOME']) if p)}
        if fonte not in tabelas[alvo[0]]['fontes']:
            tabelas[alvo[0]]['fontes'].append(fonte)
    for c in sorted(dados['colunas'], key=lambda x: (x['OBJECT_ID'], x['COLUMN_ID'])):
        id_obj = int(c['OBJECT_ID'])
        if id_obj not in por_id:
            continue
        tabelas[por_id[id_obj][0]]['colunas'].append({
            'nome': c['NOME'],
            'tipo': _tipo_sql(c['TIPO'], c['MAX_LEN'], c['PRECISAO'], c['ESCALA']),
            'nulo': bool(c['NULO']),
            'chave': (id_obj, c['NOME']) in chaves,
            'automatica': bool(c['IDENTIDADE']),
        })
    return tabelas


def _nao_localizadas(itens, banco_externo=None):
    return dict((t['nome'], {'existe': False, 'colunas': [], 'banco': banco_externo}) for t in itens)


def obter_estrutura(doc, forcar=False):
    """{'banco', 'lido_em', 'tabelas': {nome: {...}}} das tabelas fixas do aplicativo."""
    chave = doc['chave']
    with _lock:
        guardado = _cache_estrutura.get(chave)
        if guardado and not forcar and time.time() - guardado[0] < TTL_ESTRUTURA_SEG:
            return guardado[1]

    # Tabelas do banco do portal e, à parte, as de cada outro banco ('banco' na documentação)
    grupos = OrderedDict([(None, [])])
    for t in doc['tabelas']:
        grupos.setdefault(t.get('banco'), []).append(t)

    tabelas = {}
    with db.engine.connect() as conn:
        banco = _info_banco(conn)[0]
        for externo, itens in grupos.items():
            try:
                tabelas.update(_ler_grupo(conn, itens, externo or banco, externo))
            except Exception as erro:
                if externo is None:
                    raise
                # Sem acesso ao outro banco: só as tabelas dele ficam sem estrutura
                logger.warning('Tabelas do aplicativo: sem estrutura do banco %s: %s', externo, erro)
                conn.rollback()
                tabelas.update(_nao_localizadas(itens, externo))

    resultado = {'banco': banco, 'lido_em': datetime.now().strftime('%d/%m/%Y às %H:%M'), 'tabelas': tabelas}
    with _lock:
        _cache_estrutura[chave] = (time.time(), resultado)
    return resultado
