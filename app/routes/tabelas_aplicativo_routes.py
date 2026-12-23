# -*- coding: utf-8 -*-
"""
app/routes/tabelas_aplicativo_routes.py

Página de tabelas de cada aplicativo (somente admin e moderador).

  GET /tabelas-aplicativo/<chave>            -> página com o fluxo e as tabelas
  GET /tabelas-aplicativo/<chave>/estrutura  -> colunas, linhas e datas lidas do SQL Server (JSON)

Compatível com Python 3.9 e 3.12.
"""

import logging
from datetime import datetime
from functools import wraps

from flask import Blueprint, abort, flash, jsonify, redirect, render_template, request, url_for
from flask_login import current_user, login_required

from app.tabelas_aplicativo import PERFIS_PERMITIDOS, obter_documentacao
from app.tabelas_aplicativo.motor import montar_pagina, obter_estrutura

logger = logging.getLogger(__name__)

tabelas_aplicativo_bp = Blueprint('tabelas_aplicativo', __name__, url_prefix='/tabelas-aplicativo')


def _pode_ver():
    return current_user.is_authenticated and current_user.perfil in PERFIS_PERMITIDOS


@tabelas_aplicativo_bp.app_context_processor
def inject_pode_ver_tabelas():
    """Deixa 'pode_ver_tabelas' disponível em todas as telas, para mostrar ou não o botão."""
    return {'pode_ver_tabelas': _pode_ver()}


def acesso_restrito(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not _pode_ver():
            if request.endpoint == 'tabelas_aplicativo.pagina':
                flash('Acesso restrito a administradores e moderadores.', 'danger')
                return redirect(url_for('main.geinc_index'))
            return jsonify({'erro': 'Acesso restrito a administradores e moderadores.'}), 403
        return f(*args, **kwargs)
    return wrapper


@tabelas_aplicativo_bp.route('/<chave>')
@login_required
@acesso_restrito
def pagina(chave):
    doc = obter_documentacao(chave)
    if doc is None:
        abort(404)
    return render_template('tabelas_aplicativo/pagina.html', doc=doc,
                           current_year=datetime.now().year, **montar_pagina(doc))


@tabelas_aplicativo_bp.route('/<chave>/estrutura')
@login_required
@acesso_restrito
def estrutura(chave):
    doc = obter_documentacao(chave)
    if doc is None:
        return jsonify({'erro': 'Aplicativo não documentado.'}), 404
    try:
        dados = obter_estrutura(doc, forcar=request.args.get('atualizar') == '1')
    except Exception:
        logger.exception('Tabelas do aplicativo %s: erro ao ler a estrutura', chave)
        return jsonify({'erro': 'Não foi possível ler a estrutura no SQL Server agora.'}), 500
    resposta = jsonify(dados)
    resposta.headers['Cache-Control'] = 'no-store'
    return resposta
