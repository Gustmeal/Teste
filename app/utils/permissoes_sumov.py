# -*- coding: utf-8 -*-
"""
app/utils/permissoes_sumov.py
Permissão por aplicativo dentro da SUMOV.

Regra: todos têm acesso a tudo até alguém retirar. A retirada (e a devolução) fica em
DEV.APK_TB005_PERMISSOES_SISTEMA, a mesma tabela das permissões do portal, com a chave
do aplicativo da SUMOV em SISTEMA (ex.: 'sumov_laudos'). Sem linha gravada = com acesso,
por isso usuário novo já entra com tudo liberado.

Quem gerencia: admin, moderador e o Superintendente da SUMOV. Eles sempre têm acesso total.

A lista de aplicativos vem de APLICATIVOS_DOCUMENTADOS: um aplicativo novo da SUMOV
entra sozinho na tela de permissões e no bloqueio.

Compatível com Python 3.9 e 3.12.
"""

from collections import OrderedDict
from datetime import datetime

from flask import flash, g, jsonify, redirect, request, url_for
from flask_login import current_user

from app import db
from app.models.permissao_sistema import PermissaoSistema
from app.models.usuario import Empregado, Usuario

AREA_SUMOV = 'SUMOV'
PERFIS_GESTORES = ('admin', 'moderador')
CHAVE_PERMISSOES = 'sumov_permissoes'       # a própria tela de permissões não é um aplicativo a liberar


def aplicativos():
    """OrderedDict {chave: {nome, icone, enderecos}} dos aplicativos controlados."""
    from app.tabelas_aplicativo import APLICATIVOS_DOCUMENTADOS, obter_documentacao

    apps = OrderedDict()
    for chave in APLICATIVOS_DOCUMENTADOS:
        if not chave.startswith('sumov_') or chave == CHAVE_PERMISSOES:
            continue
        doc = obter_documentacao(chave)
        enderecos = ['/sumov' + e for lista in (doc.get('rotas') or {}).values() for e in lista]
        apps[chave] = {'nome': doc['nome'], 'icone': doc['icone'],
                       'enderecos': tuple(enderecos) or ('/sumov/siscalculo',)}
    return apps


def _eh_gestor(perfil, cargo, area):
    if perfil in PERFIS_GESTORES:
        return True
    return 'SUPERINTENDENTE' in (cargo or '').upper() and (area or '').strip().upper() == AREA_SUMOV


def pode_gerenciar():
    """Admin, moderador ou Superintendente da SUMOV."""
    return current_user.is_authenticated and _eh_gestor(current_user.perfil, current_user.cargo, current_user.area)


def acessos_do_usuario():
    """Conjunto das chaves que o usuário logado pode abrir (uma consulta por requisição)."""
    if 'acessos_sumov' not in g:
        chaves = set(aplicativos())
        if not pode_gerenciar():
            chaves -= _retirados([current_user.id]).get(int(current_user.id), set())
        g.acessos_sumov = chaves
    return g.acessos_sumov


def _retirados(ids=None):
    """{usuario_id: {chaves sem acesso}}. Sem ids, traz de todos os usuários."""
    consulta = db.session.query(PermissaoSistema.USUARIO_ID, PermissaoSistema.SISTEMA).filter(
        PermissaoSistema.SISTEMA.in_(list(aplicativos())),
        PermissaoSistema.TEM_ACESSO == False,       # noqa: E712 (comparação do SQLAlchemy)
        PermissaoSistema.DELETED_AT.is_(None))
    if ids is not None:
        consulta = consulta.filter(PermissaoSistema.USUARIO_ID.in_(ids))
    saida = {}
    for uid, sistema in consulta.all():
        saida.setdefault(uid, set()).add(sistema)
    return saida


# ----------------------------------------------------------------------
# Bloqueio
# ----------------------------------------------------------------------
def _app_da_rota():
    """Aplicativo dono do endereço chamado, ou None (menu, permissões, telas gerais)."""
    regra = request.url_rule.rule if request.url_rule else ''
    for chave, app in aplicativos().items():
        if any(regra == e or regra.startswith(e + '/') for e in app['enderecos']):
            return chave, app['nome']
    return None


def bloquear_sem_acesso():
    """before_request da SUMOV: barra quem não tem acesso, mesmo digitando o endereço."""
    if not current_user.is_authenticated:
        return None                                 # o @login_required da rota cuida
    dono = _app_da_rota()
    if dono is None or dono[0] in acessos_do_usuario():
        return None
    mensagem = 'Você não tem acesso ao aplicativo {}. Peça ao Superintendente da SUMOV.'.format(dono[1])
    if 'text/html' in (request.headers.get('Accept') or '') and \
            request.headers.get('X-Requested-With') != 'XMLHttpRequest':
        flash(mensagem, 'warning')
        return redirect(url_for('sumov.index'))
    return jsonify({'success': False, 'message': mensagem, 'error': mensagem}), 403


# ----------------------------------------------------------------------
# Gestão
# ----------------------------------------------------------------------
def listar_pessoas():
    """
    Usuários ativos do portal que hoje são da SUMOV. Quem saiu da área só continua na
    lista enquanto tiver algum acesso retirado, para que alguém possa devolver.
    """
    apps = aplicativos()
    retirados = _retirados()
    linhas = db.session.query(
        Usuario.ID, Usuario.NOME, Usuario.EMAIL, Usuario.PERFIL,
        Empregado.sgSuperintendencia, Empregado.sgSetor, Empregado.dsCargo, Empregado.DT_REFERENCIA
    ).outerjoin(Empregado, Empregado.pkPessoa == Usuario.FK_PESSOA).filter(
        Usuario.ATIVO == True, Usuario.DELETED_AT.is_(None)     # noqa: E712
    ).all()

    # A tabela de empregados pode repetir a pessoa: vale a referência mais recente
    atuais = {}
    for r in linhas:
        ref = str(r.DT_REFERENCIA or '')
        if r.ID not in atuais or ref > atuais[r.ID][0]:
            atuais[r.ID] = (ref, r)

    pessoas = []
    for _ref, r in atuais.values():
        area, setor = (r.sgSuperintendencia or '').strip().upper(), (r.sgSetor or '').strip().upper()
        da_area = AREA_SUMOV in (area, setor)
        gestor = _eh_gestor(r.PERFIL, r.dsCargo, area)
        sem = set() if gestor else retirados.get(r.ID, set())
        if not da_area and not sem:
            continue
        pessoas.append({'id': r.ID, 'nome': r.NOME, 'email': r.EMAIL, 'setor': setor or area or '-',
                        'cargo': (r.dsCargo or '').strip(), 'da_area': da_area, 'gestor': gestor,
                        'acessos': [c for c in apps if c not in sem]})
    pessoas.sort(key=lambda p: (not p['da_area'], p['gestor'], (p['nome'] or '').upper()))
    return pessoas


def salvar(usuarios, chaves, acesso):
    """
    Libera ou retira os aplicativos informados para as pessoas informadas.
    Devolve [(pessoa, [chaves alteradas])] só de quem mudou. Lança ValueError se o
    pedido citar aplicativo ou pessoa que a tela não permite.
    """
    apps = aplicativos()
    chaves = [c for c in apps if c in set(chaves)] if all(c in apps for c in chaves) else []
    pessoas = dict((p['id'], p) for p in listar_pessoas())
    if not chaves or not usuarios or any(u not in pessoas for u in usuarios):
        raise ValueError('Pessoa ou aplicativo inválido. Atualize a página e tente de novo.')
    if any(pessoas[u]['gestor'] for u in usuarios):
        raise ValueError('Administradores, moderadores e o Superintendente da SUMOV sempre têm acesso total.')

    existentes = {}
    for p in PermissaoSistema.query.filter(PermissaoSistema.USUARIO_ID.in_(usuarios),
                                           PermissaoSistema.SISTEMA.in_(chaves)).all():
        existentes.setdefault((p.USUARIO_ID, p.SISTEMA), []).append(p)

    mudancas = []
    for uid in sorted(set(usuarios)):
        mudou = [c for c in chaves if (c in pessoas[uid]['acessos']) != acesso]
        for chave in mudou:
            registros = existentes.get((uid, chave))
            if registros:
                for p in registros:
                    p.TEM_ACESSO, p.DELETED_AT, p.UPDATED_AT = acesso, None, datetime.utcnow()
            else:
                db.session.add(PermissaoSistema(USUARIO_ID=uid, SISTEMA=chave, TEM_ACESSO=acesso))
        if mudou:
            mudancas.append((pessoas[uid], mudou))
    db.session.commit()
    return mudancas
