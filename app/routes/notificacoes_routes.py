# app/routes/notificacoes_routes.py
"""
Notificações: cadastro (admin/moderador), central de avisos do usuário e API do navegador.
As regras ficam em app/utils/notificacoes.py. Compatível com Python 3.9 e 3.12.
"""
from datetime import datetime
from functools import wraps
from io import BytesIO

from flask import Blueprint, abort, flash, jsonify, redirect, render_template, request, send_file, url_for
from flask_login import current_user, login_required
from markupsafe import Markup

from app import db
from app.models.notificacao import Notificacao, NotificacaoVisualizacao
from app.models.usuario import Usuario
from app.utils import notificacoes as regras
from app.utils.audit import registrar_log
from app.utils.log_seguro import log_erro

notificacoes_bp = Blueprint('notificacoes', __name__, url_prefix='/notificacoes')


def admin_ou_moderador_required(f):
    """Decorator para restringir acesso a admin e moderador"""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if current_user.perfil not in ['admin', 'moderador']:
            flash('Acesso negado. Apenas administradores e moderadores.', 'danger')
            return redirect(url_for('main.geinc_index'))
        return f(*args, **kwargs)

    return decorated_function


@notificacoes_bp.app_context_processor
def inject_avisos():
    """Disponibiliza as configurações dos avisos ao base.html e à tela de login."""
    return {'avisos_intervalo_seg': regras.INTERVALO_CONSULTA_SEG,
            'avisos_tela_login': regras.avisos_tela_login}


@notificacoes_bp.app_template_filter('html_aviso')
def html_aviso(texto):
    return Markup(regras.limpar_html(texto))


# ================================================================ auxiliares
def _obter_ou_404(id):
    notificacao = Notificacao.query.filter_by(ID=id, DELETED_AT=None).first()
    if notificacao is None:
        abort(404)
    return notificacao


def _data(texto):
    texto = (texto or '').strip()
    return datetime.strptime(texto[:16], '%Y-%m-%dT%H:%M') if texto else None


def _ler_formulario():
    """Lê e valida o formulário. Devolve (dados, erros)."""
    f = request.form
    dados = {
        'titulo': (f.get('titulo') or '').strip(),
        'mensagem': (f.get('mensagem') or '').strip(),
        'tipo': f.get('tipo') if f.get('tipo') in regras.TIPOS else 'modal',
        'prioridade': f.get('prioridade') if f.get('prioridade') in regras.PRIORIDADES else 'normal',
        'confirmar': f.get('confirmar') == '1',
        'login': f.get('login') == '1',
        'periodos': [],
        'publico': set(),
    }
    erros = []
    if not dados['titulo'] or not dados['mensagem']:
        erros.append('Título e mensagem são obrigatórios.')
    if len(dados['titulo']) > 200:
        erros.append('O título deve ter no máximo 200 caracteres.')

    try:
        for inicio, fim in zip(f.getlist('dt_inicio'), f.getlist('dt_fim')):
            periodo = (_data(inicio), _data(fim))
            if periodo != (None, None):
                dados['periodos'].append(periodo)
    except ValueError:
        erros.append('Data/hora inválida.')
    dados['periodos'].sort(key=lambda p: p[0] or datetime.min)
    for i, (inicio, fim) in enumerate(dados['periodos']):
        if inicio and fim and fim <= inicio:
            erros.append('A data final deve ser posterior à inicial.')
        if i > 0:
            fim_anterior = dados['periodos'][i - 1][1]
            if inicio is None or fim_anterior is None:
                erros.append('Com mais de um período, informe o fim de cada um e o início do seguinte.')
            elif inicio <= fim_anterior:
                erros.append('Os períodos não podem se sobrepor.')

    if f.get('destino') == 'especifico':
        for tipo in regras.TIPOS_PUBLICO:
            for valor in f.getlist('publico_' + tipo.lower()):
                if valor.strip():
                    dados['publico'].add((tipo, valor.strip()[:50]))
        if not dados['publico']:
            erros.append('Selecione ao menos um perfil, área, setor ou usuário.')
    return dados, erros


def _gravar(notificacao, dados, pedir_releitura):
    """Grava o aviso e as tabelas extras na mesma transação."""
    periodos = dados['periodos']
    notificacao.TITULO = dados['titulo']
    notificacao.MENSAGEM = dados['mensagem']
    notificacao.TIPO = dados['tipo']
    notificacao.PRIORIDADE = dados['prioridade']
    notificacao.DT_INICIO = periodos[0][0] if periodos else None
    notificacao.DT_FIM = periodos[-1][1] if periodos else None
    db.session.add(notificacao)
    db.session.flush()

    if regras.avancado():
        Config, Publico, Periodo, _ = regras._modelos_extras()
        config = db.session.get(Config, notificacao.ID)
        if config is None:
            config = Config(NOTIFICACAO_ID=notificacao.ID)
            db.session.add(config)
        config.EXIGE_CONFIRMACAO = dados['confirmar']
        config.EXIBIR_LOGIN = dados['login']
        if pedir_releitura:
            config.RELER_DESDE = regras.agora_utc().replace(microsecond=0)
        Publico.query.filter_by(NOTIFICACAO_ID=notificacao.ID).delete(synchronize_session=False)
        Periodo.query.filter_by(NOTIFICACAO_ID=notificacao.ID).delete(synchronize_session=False)
        for tipo, valor in sorted(dados['publico']):
            db.session.add(Publico(NOTIFICACAO_ID=notificacao.ID, TIPO=tipo, VALOR=valor))
        if len(periodos) > 1:
            for inicio, fim in periodos:
                db.session.add(Periodo(NOTIFICACAO_ID=notificacao.ID, DT_INICIO=inicio, DT_FIM=fim))
    db.session.commit()
    regras.limpar_cache()


def _tela_formulario(aviso, id=None):
    usuarios = regras.usuarios_do_portal() if regras.avancado() else []
    modelos = []
    if regras.avancado():
        Modelo = regras._modelos_extras()[3]
        modelos = [{'id': m.ID, 'nome': m.NOME, 'titulo': m.TITULO, 'mensagem': m.MENSAGEM,
                    'tipo': m.TIPO, 'prioridade': m.PRIORIDADE}
                   for m in Modelo.query.order_by(Modelo.NOME).all()]
    grupos = [
        ('PERFIL', 'Perfis', [(p, p.capitalize()) for p in sorted({u['perfil'] for u in usuarios if u['perfil']})]),
        ('AREA', 'Áreas', [(a, a) for a in sorted({u['area'] for u in usuarios if u['area']})]),
        ('SETOR', 'Setores', [(s, s) for s in sorted({u['setor'] for u in usuarios if u['setor']})]),
        ('USUARIO', 'Usuários', [(str(u['id']), u['nome']) for u in usuarios]),
    ]
    return render_template('notificacoes/form.html', aviso=aviso, id=id, grupos=grupos,
                           modelos=modelos, avancado=regras.avancado())


# ================================================================ administração
@notificacoes_bp.route('/')
@login_required
@admin_ou_moderador_required
def index():
    """Lista todas as notificações (apenas admin/moderador)"""
    if not regras.avancado():
        regras.preparar_tabelas()  # tabelas podem ter sido criadas pelo script SQL

    avisos = regras.montar_avisos(Notificacao.query.filter(
        Notificacao.DELETED_AT.is_(None)).order_by(Notificacao.ID.desc()).all())
    usuarios = regras.usuarios_do_portal()
    autores = dict(db.session.query(Usuario.ID, Usuario.NOME).all())

    V = NotificacaoVisualizacao
    leituras = {}
    for notificacao_id, usuario_id, ultima in db.session.query(
            V.NOTIFICACAO_ID, V.USUARIO_ID, db.func.max(V.VISUALIZADO_AT)).group_by(
            V.NOTIFICACAO_ID, V.USUARIO_ID):
        leituras.setdefault(notificacao_id, {})[usuario_id] = ultima

    for aviso in avisos:
        _, desde, aviso['situacao'] = regras.situacao(aviso)
        publico = regras.publico_do_aviso(aviso, usuarios)
        lidas = leituras.get(aviso['id'], {})
        aviso['total_publico'] = len(publico)
        aviso['total_lidas'] = sum(1 for u in publico if regras.leitura_vale(lidas.get(u['id']), desde))
        aviso['percentual'] = (aviso['total_lidas'] * 100.0 / len(publico)) if publico else 0
        aviso['autor'] = autores.get(aviso['criado_por'], '-')
        aviso['criado_em'] = regras.para_local(aviso['criado_em'])

    return render_template('notificacoes/index.html', avisos=avisos, avancado=regras.avancado())


@notificacoes_bp.route('/nova', methods=['GET', 'POST'])
@login_required
@admin_ou_moderador_required
def nova():
    """Criar nova notificação"""
    if request.method == 'POST':
        dados, erros = _ler_formulario()
        if not erros:
            try:
                notificacao = Notificacao(CRIADO_POR=current_user.id, ATIVO=True)
                _gravar(notificacao, dados, pedir_releitura=False)
                registrar_log(acao='criar', entidade='notificacao', entidade_id=notificacao.ID,
                              descricao=f'Notificação criada: {notificacao.TITULO}')
                flash('Notificação criada com sucesso!', 'success')
                return redirect(url_for('notificacoes.index'))
            except Exception as e:
                db.session.rollback()
                erros.append(f'Erro ao criar notificação: {str(e)}')
        for erro in dict.fromkeys(erros):
            flash(erro, 'danger')
        return _tela_formulario(dados)
    return _tela_formulario(None)


@notificacoes_bp.route('/editar/<int:id>', methods=['GET', 'POST'])
@login_required
@admin_ou_moderador_required
def editar(id):
    """Editar notificação existente"""
    notificacao = _obter_ou_404(id)
    if request.method == 'POST':
        dados, erros = _ler_formulario()
        if not erros:
            try:
                _gravar(notificacao, dados, pedir_releitura=request.form.get('reler') == '1')
                registrar_log(acao='atualizar', entidade='notificacao', entidade_id=id,
                              descricao=f'Notificação atualizada: {notificacao.TITULO}')
                flash('Notificação atualizada com sucesso!', 'success')
                return redirect(url_for('notificacoes.index'))
            except Exception as e:
                db.session.rollback()
                erros.append(f'Erro ao atualizar: {str(e)}')
        for erro in dict.fromkeys(erros):
            flash(erro, 'danger')
        return _tela_formulario(dados, id)
    return _tela_formulario(regras.montar_avisos([notificacao])[0], id)


@notificacoes_bp.route('/alternar-status/<int:id>', methods=['POST'])
@login_required
@admin_ou_moderador_required
def alternar_status(id):
    """Ativa ou desativa uma notificação"""
    notificacao = _obter_ou_404(id)
    try:
        notificacao.ATIVO = not notificacao.ATIVO
        status = 'ativada' if notificacao.ATIVO else 'desativada'
        db.session.commit()
        regras.limpar_cache()
        registrar_log(acao='atualizar', entidade='notificacao', entidade_id=id,
                      descricao=f'Notificação {status}: {notificacao.TITULO}')
        flash(f'Notificação {status} com sucesso!', 'success')
    except Exception as e:
        db.session.rollback()
        flash(f'Erro: {str(e)}', 'danger')
    return redirect(url_for('notificacoes.index'))


@notificacoes_bp.route('/excluir/<int:id>', methods=['POST'])
@login_required
@admin_ou_moderador_required
def excluir(id):
    """Soft delete de notificação"""
    notificacao = _obter_ou_404(id)
    try:
        notificacao.DELETED_AT = regras.agora_utc()
        db.session.commit()
        regras.limpar_cache()
        registrar_log(acao='excluir', entidade='notificacao', entidade_id=id,
                      descricao=f'Notificação excluída: {notificacao.TITULO}')
        flash('Notificação excluída com sucesso!', 'warning')
    except Exception as e:
        db.session.rollback()
        flash(f'Erro: {str(e)}', 'danger')
    return redirect(url_for('notificacoes.index'))


@notificacoes_bp.route('/previa', methods=['POST'])
@login_required
@admin_ou_moderador_required
def previa():
    """Devolve o aviso como será exibido, sem gravar nada"""
    dados, _ = _ler_formulario()
    return jsonify({'titulo': dados['titulo'] or '(sem título)', 'tipo': dados['tipo'],
                    'mensagem': regras.limpar_html(dados['mensagem']),
                    'prioridade': dados['prioridade'], 'confirmar': dados['confirmar']})


@notificacoes_bp.route('/modelos/salvar', methods=['POST'])
@login_required
@admin_ou_moderador_required
def salvar_modelo():
    """Guarda o texto do formulário como modelo reutilizável"""
    dados, _ = _ler_formulario()
    nome = (request.form.get('nome_modelo') or '').strip()[:100]
    if not regras.avancado():
        return jsonify({'success': False, 'message': 'Recurso indisponível no modo básico.'}), 400
    if not nome or not dados['titulo'] or not dados['mensagem'] or len(dados['titulo']) > 200:
        return jsonify({'success': False, 'message': 'Informe nome do modelo, título e mensagem.'}), 400
    try:
        Modelo = regras._modelos_extras()[3]
        modelo = Modelo(NOME=nome, TITULO=dados['titulo'], MENSAGEM=dados['mensagem'],
                        TIPO=dados['tipo'], PRIORIDADE=dados['prioridade'])
        db.session.add(modelo)
        db.session.commit()
        registrar_log(acao='criar', entidade='notificacao_modelo', entidade_id=modelo.ID,
                      descricao=f'Modelo de notificação criado: {nome}')
        return jsonify({'success': True, 'modelo': {
            'id': modelo.ID, 'nome': nome, 'titulo': dados['titulo'], 'mensagem': dados['mensagem'],
            'tipo': dados['tipo'], 'prioridade': dados['prioridade']}})
    except Exception as e:
        db.session.rollback()
        log_erro(f'Erro ao salvar modelo de notificação: {e}')
        return jsonify({'success': False, 'message': 'Não foi possível salvar o modelo.'}), 500


@notificacoes_bp.route('/modelos/excluir/<int:id>', methods=['POST'])
@login_required
@admin_ou_moderador_required
def excluir_modelo(id):
    """Exclui um modelo de texto"""
    if not regras.avancado():
        return jsonify({'success': False, 'message': 'Recurso indisponível no modo básico.'}), 400
    try:
        modelo = db.session.get(regras._modelos_extras()[3], id)
        if modelo is not None:
            nome = modelo.NOME
            db.session.delete(modelo)
            db.session.commit()
            registrar_log(acao='excluir', entidade='notificacao_modelo', entidade_id=id,
                          descricao=f'Modelo de notificação excluído: {nome}')
        return jsonify({'success': True})
    except Exception as e:
        db.session.rollback()
        log_erro(f'Erro ao excluir modelo de notificação: {e}')
        return jsonify({'success': False, 'message': 'Não foi possível excluir o modelo.'}), 500


# ================================================================ quem leu / quem não leu
def _painel_leitura(notificacao):
    aviso = regras.montar_avisos([notificacao])[0]
    _, desde, aviso['situacao'] = regras.situacao(aviso)
    V = NotificacaoVisualizacao
    leituras = dict(db.session.query(V.USUARIO_ID, db.func.max(V.VISUALIZADO_AT)).filter(
        V.NOTIFICACAO_ID == notificacao.ID).group_by(V.USUARIO_ID).all())
    leram, faltam, areas = [], [], {}
    for u in regras.publico_do_aviso(aviso, regras.usuarios_do_portal()):
        area = areas.setdefault(u['area'] or 'Sem área', {'total': 0, 'leram': 0})
        area['total'] += 1
        lida_em = leituras.get(u['id'])
        if regras.leitura_vale(lida_em, desde):
            area['leram'] += 1
            leram.append(dict(u, lida_em=regras.para_local(lida_em)))
        else:
            faltam.append(u)
    leram.sort(key=lambda u: u['lida_em'], reverse=True)
    return aviso, leram, faltam, sorted(areas.items())


@notificacoes_bp.route('/visualizacoes/<int:id>')
@login_required
@admin_ou_moderador_required
def visualizacoes(id):
    """Quem leu e quem ainda não leu a notificação"""
    aviso, leram, faltam, areas = _painel_leitura(_obter_ou_404(id))
    return render_template('notificacoes/visualizacoes.html', aviso=aviso, leram=leram,
                           faltam=faltam, areas=areas)


@notificacoes_bp.route('/visualizacoes/<int:id>/excel')
@login_required
@admin_ou_moderador_required
def exportar_visualizacoes(id):
    """Planilha com quem leu e quem não leu"""
    from openpyxl import Workbook
    from openpyxl.styles import Font

    _, leram, faltam, _ = _painel_leitura(_obter_ou_404(id))
    planilha = Workbook()
    abas = ((planilha.active, 'Leram', leram), (planilha.create_sheet(), 'Não leram', faltam))
    for aba, nome, pessoas in abas:
        aba.title = nome
        aba.append(['Nome', 'E-mail', 'Perfil', 'Área', 'Setor', 'Lido em'])
        for celula in aba[1]:
            celula.font = Font(bold=True)
        for p in pessoas:
            aba.append([p['nome'], p['email'], p['perfil'], p['area'], p['setor'], p.get('lida_em')])
            aba.cell(row=aba.max_row, column=6).number_format = 'dd/mm/yyyy hh:mm'
        for coluna, largura in zip('ABCDEF', (38, 38, 14, 12, 12, 18)):
            aba.column_dimensions[coluna].width = largura
    arquivo = BytesIO()
    planilha.save(arquivo)
    arquivo.seek(0)
    return send_file(arquivo, as_attachment=True, download_name=f'leitura_notificacao_{id}.xlsx',
                     mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')


# ================================================================ usuário
@notificacoes_bp.route('/minhas')
@login_required
def minhas():
    """Central de avisos: histórico do que foi publicado para o usuário"""
    return render_template('notificacoes/minhas.html',
                           avisos=regras.historico_do_usuario(current_user.id, current_user.perfil))


@notificacoes_bp.route('/obter-nao-lidas', methods=['GET'])
@login_required
def obter_nao_lidas():
    """API: avisos pendentes do usuário atual"""
    try:
        pendentes = regras.pendentes_do_usuario(current_user.id, current_user.perfil)
        resposta = jsonify({'notificacoes': pendentes})
        resposta.headers['Cache-Control'] = 'no-store'
        return resposta
    except Exception as e:
        db.session.rollback()
        log_erro(f'Erro ao buscar notificações: {e}')
        return jsonify({'error': 'Não foi possível buscar os avisos.'}), 500


@notificacoes_bp.route('/marcar-visualizada/<int:id>', methods=['POST'])
@login_required
def marcar_visualizada(id):
    """API: registra a leitura. Repetir a chamada não gera leitura duplicada."""
    notificacao = Notificacao.query.filter_by(ID=id, DELETED_AT=None).first()
    if notificacao is None:
        return jsonify({'success': True})  # aviso excluído: nada mais a registrar
    try:
        _, desde, _ = regras.situacao(regras.montar_avisos([notificacao])[0])
        ultima = regras.ultimas_leituras([id], current_user.id).get(id)
        if not regras.leitura_vale(ultima, desde):
            db.session.add(NotificacaoVisualizacao(NOTIFICACAO_ID=id, USUARIO_ID=current_user.id,
                                                   VISUALIZADO_AT=regras.agora_utc()))
            db.session.commit()
        return jsonify({'success': True})
    except Exception as e:
        db.session.rollback()
        log_erro(f'Erro ao registrar leitura da notificação {id}: {e}')
        return jsonify({'success': False}), 500
