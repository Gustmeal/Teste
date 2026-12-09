from flask import Blueprint, render_template, redirect, url_for
from flask_login import login_required, current_user
from datetime import datetime

from app.utils.portal_inicio import montar_pagina_inicial

main_bp = Blueprint('main', __name__)

@main_bp.context_processor
def inject_current_year():
    return {'current_year': datetime.utcnow().year}

@main_bp.route('/geinc')
@login_required
def geinc_index():
    # Todos os dados da tela inicial (cards, permissões, selos, recentes e números do topo)
    # são montados no backend em app/utils/portal_inicio.py
    pagina = montar_pagina_inicial(current_user)
    return render_template('geinc/index.html', pagina=pagina)
