# app/routes/teletrabalho_routes.py
from flask import Blueprint, render_template, request, redirect, url_for, flash, jsonify
from flask_login import login_required, current_user
from app import db
from app.models.teletrabalho import Teletrabalho, Feriado, BloqueioDia
from app.models.usuario import Usuario, Empregado
from app.utils.audit import registrar_log
from datetime import datetime, timedelta, date
from sqlalchemy import and_, or_, func, text, extract
import calendar
import math
from app.models.teletrabalho import ConfigAreaTeletrabalho
from flask import send_file
from io import BytesIO
from reportlab.lib.pagesizes import letter
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib import colors
from reportlab.lib.units import inch
from app.models.teletrabalho import Teletrabalho, ConfigAreaTeletrabalho, Feriado, BloqueioDia, Calendario
from app.models.teletrabalho import montar_info_dias_mes



teletrabalho_bp = Blueprint('teletrabalho', __name__, url_prefix='/teletrabalho')

# Regra de negócio: máximo de dias de teletrabalho por pessoa no mês
# (2 blocos de 3 dias consecutivos ou 5 dias corridos)
LIMITE_DIAS_MES = 6

# Primeiro mês em que o sistema de teletrabalho passou a funcionar
ANO_INICIO_TELETRABALHO = 2025
MES_INICIO_TELETRABALHO = 10

MESES_PT = ['Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho',
            'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro']



def verificar_nivel_acesso_teletrabalho(usuario):
    """
    Determina o nível de acesso do usuário no sistema de teletrabalho

    PRIORIDADE:
    1. GERENTE (cargo) → retorna 'gerente' (vê apenas sua área)
    2. ADMIN (perfil) → retorna 'admin' (vê tudo)
    3. MODERADOR (perfil, não gerente) → retorna 'moderador' (vê tudo)
    4. USUÁRIO → retorna 'usuario' (vê apenas próprios dados)

    IMPORTANTE: Gerente prevalece sobre moderador!
    Se alguém é gerente E moderador, será tratado como gerente.
    """
    # 1. PRIORIDADE: Verificar se é GERENTE (pelo cargo)
    if usuario.empregado and usuario.empregado.dsCargo:
        if 'GERENTE' in usuario.empregado.dsCargo.upper():
            return 'gerente'

    # 2. Se não é gerente, verificar perfil ADMIN
    if usuario.PERFIL == 'admin':
        return 'admin'

    # 3. Se não é gerente nem admin, verificar MODERADOR
    if usuario.PERFIL == 'moderador':
        return 'moderador'

    # 4. Usuário comum
    return 'usuario'


def eh_gestor_ou_admin(usuario):
    """Verifica se o usuário é gestor, admin ou moderador"""
    nivel = verificar_nivel_acesso_teletrabalho(usuario)
    return nivel in ['gerente', 'admin', 'moderador']


def pode_ver_todas_areas(usuario):
    """Verifica se o usuário pode ver todas as áreas (admin ou moderador não-gerente)"""
    nivel = verificar_nivel_acesso_teletrabalho(usuario)
    return nivel in ['admin', 'moderador']


def eh_admin_ou_moderador_perfil(usuario):
    """Perfil do portal admin/moderador (independe do cargo de gerente)."""
    return (usuario.PERFIL or '').lower() in ('admin', 'moderador')


def eh_dia_util(data):
    """Dia útil pela fonte oficial (PAR_TB020_CALENDARIO, com fallback em feriados)."""
    return Calendario.eh_dia_util(data)


def motivo_dia_nao_util(data):
    """Texto amigável explicando por que a data não é útil."""
    feriado = Feriado.obter_feriado(data)
    if feriado:
        return feriado.DS_FERIADO
    if data.weekday() >= 5:
        return 'fim de semana'
    return 'ponto facultativo / dia não útil'


def area_do_usuario(usuario):
    """Superintendência do empregado vinculado ao usuário (ou None)."""
    if usuario and usuario.empregado and usuario.empregado.sgSuperintendencia:
        return usuario.empregado.sgSuperintendencia
    return None


def gerente_pode_acessar_area(usuario_logado, area_alvo):
    """
    Gerente só mexe na própria área. Admin/moderador (não gerente) em qualquer área.
    Retorna (permitido, mensagem_erro).
    """
    nivel = verificar_nivel_acesso_teletrabalho(usuario_logado)
    if nivel in ('admin', 'moderador'):
        return True, None
    if nivel == 'gerente':
        area_gerente = area_do_usuario(usuario_logado)
        if not area_gerente:
            return False, 'Gerente sem vínculo de empregado/área.'
        if area_alvo != area_gerente:
            return False, 'Você só pode gerenciar pessoas da sua área.'
        return True, None
    return False, 'Sem permissão.'


def resolver_area_consulta(usuario, area_solicitada):
    """
    Define qual área o usuário pode CONSULTAR/EXPORTAR:
    - admin/moderador: a área pedida (ou a própria, se não pediu)
    - gerente e usuário comum: sempre a própria área (ignora o parâmetro)
    """
    if pode_ver_todas_areas(usuario):
        return area_solicitada or area_do_usuario(usuario)
    return area_do_usuario(usuario)


def mes_referencia_valido(mes_referencia):
    """Valida o formato AAAAMM."""
    if not mes_referencia or len(mes_referencia) != 6 or not mes_referencia.isdigit():
        return False
    return 1 <= int(mes_referencia[4:]) <= 12


def nome_mes_extenso(ano, mes, separador=' de '):
    return f"{MESES_PT[mes - 1]}{separador}{ano}"

def calcular_limite_area(area, tipo_area, percentual=30.0):
    """
    Calcula limite baseado em ConfigAreaTeletrabalho (se existir)
    ou conta pessoas reais na área
    """
    from app.models.teletrabalho import ConfigAreaTeletrabalho

    # Buscar configuração salva
    config = ConfigAreaTeletrabalho.query.filter_by(
        AREA=area,
        TIPO_AREA=tipo_area,
        DELETED_AT=None
    ).first()

    if config:
        # Usar configuração personalizada
        qtd = config.QTD_TOTAL_PESSOAS
        percentual = float(config.PERCENTUAL_LIMITE)
    else:
        # Contar pessoas reais na área
        if tipo_area == 'setor':
            qtd = Empregado.query.filter(
                Empregado.sgSetor == area,
                Empregado.fkStatus == 1
            ).count()
        elif tipo_area == 'superintendencia':
            qtd = Empregado.query.filter(
                Empregado.sgSuperintendencia == area,
                Empregado.fkStatus == 1
            ).count()
        else:
            qtd = Empregado.query.filter(
                Empregado.sgDiretoria == area,
                Empregado.fkStatus == 1
            ).count()

    limite = (qtd * percentual) / 100.0
    return math.ceil(limite), qtd


def calcular_resumo_pessoas(mes_ref, area, tipo_area):
    """
    Calcula resumo de pessoas e quantidade de dias de teletrabalho no mês

    Retorna lista com:
    - Nome da pessoa
    - Quantidade de dias de teletrabalho no mês
    - Lista com as datas específicas
    """
    try:
        # Buscar todos os teletrabalhos aprovados da área no mês
        teletrabalhos = Teletrabalho.query.join(
            Usuario, Teletrabalho.USUARIO_ID == Usuario.ID
        ).filter(
            Teletrabalho.MES_REFERENCIA == mes_ref,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_AREA == tipo_area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).order_by(Usuario.NOME).all()

        # Agrupar por usuário
        resumo = {}
        for t in teletrabalhos:
            usuario_id = t.USUARIO_ID
            usuario_nome = t.usuario.NOME if t.usuario else "Desconhecido"

            if usuario_id not in resumo:
                resumo[usuario_id] = {
                    'nome': usuario_nome,
                    'quantidade': 0,
                    'datas': []
                }

            resumo[usuario_id]['quantidade'] += 1
            resumo[usuario_id]['datas'].append(t.DATA_TELETRABALHO)

        # Converter para lista ordenada por nome
        lista_resumo = sorted(resumo.values(), key=lambda x: x['nome'])

        return lista_resumo

    except Exception as e:
        print(f"[ERRO] calcular_resumo_pessoas: {str(e)}")
        import traceback
        traceback.print_exc()
        return []


def obter_areas_disponiveis():
    """Retorna lista de áreas disponíveis"""
    areas = []

    superintendencias = db.session.query(
        Empregado.sgSuperintendencia,
        func.count(Empregado.pkPessoa).label('qtd')
    ).filter(
        Empregado.sgSuperintendencia.isnot(None),
        Empregado.sgSuperintendencia != '',
        Empregado.fkStatus == 1
    ).group_by(Empregado.sgSuperintendencia).all()

    for sup, qtd in superintendencias:
        areas.append({
            'area': sup,
            'tipo': 'superintendencia',
            'qtd_pessoas': qtd
        })

    return areas


def gerar_opcoes_periodo(meses_a_frente=12):
    """
    Gera as opções de mês (valor AAAAMM) desde o início do sistema
    (outubro/2025) até 'meses_a_frente' meses depois do mês atual.
    Não tem mais ano final fixo: acompanha a data de hoje.
    """
    periodos = []
    hoje = date.today()

    total_meses_fim = hoje.year * 12 + (hoje.month - 1) + meses_a_frente
    ano, mes = ANO_INICIO_TELETRABALHO, MES_INICIO_TELETRABALHO

    while ano * 12 + (mes - 1) <= total_meses_fim:
        periodos.append({
            'valor': f"{ano}{mes:02d}",
            'nome': nome_mes_extenso(ano, mes, '/'),
            'ano': ano,
            'mes': mes
        })
        mes += 1
        if mes > 12:
            mes = 1
            ano += 1

    return periodos


def periodos_a_partir_do_mes_atual(quantidade=12):
    """Mês atual + próximos meses (usado nos cards da tela inicial)."""
    mes_atual = date.today().strftime('%Y%m')
    return [p for p in gerar_opcoes_periodo() if p['valor'] >= mes_atual][:quantidade]



@teletrabalho_bp.route('/')
@login_required
def index():
    """Página principal do sistema de teletrabalho"""
    try:
        usuario = Usuario.query.get(current_user.id)
        empregado = usuario.empregado

        if current_user.perfil == 'admin':
            if not empregado:
                areas = obter_areas_disponiveis()
                periodos = gerar_opcoes_periodo()

                return render_template('teletrabalho/index.html',
                                       area='Admin (selecione área)',
                                       tipo_area='superintendencia',
                                       limite=0,
                                       total_pessoas=0,
                                       eh_gestor=True,
                                       areas=areas,
                                       meses_disponiveis=periodos_a_partir_do_mes_atual(),
                                       admin_sem_empregado=True)

            area = empregado.sgSuperintendencia
            tipo_area = 'superintendencia'
            limite, total_pessoas = calcular_limite_area(area, tipo_area)
            areas = obter_areas_disponiveis()
        else:
            if not empregado:
                flash('Usuário sem vínculo com empregado. Entre em contato com o RH.', 'warning')
                return redirect(url_for('main.geinc_index'))

            area = empregado.sgSuperintendencia
            tipo_area = 'superintendencia'
            limite, total_pessoas = calcular_limite_area(area, tipo_area)
            areas = None

        periodos = gerar_opcoes_periodo()

        return render_template('teletrabalho/index.html',
                               area=area,
                               tipo_area=tipo_area,
                               limite=limite,
                               total_pessoas=total_pessoas,
                               eh_gestor=eh_gestor_ou_admin(usuario),
                               areas=areas,
                               meses_disponiveis=periodos_a_partir_do_mes_atual(),
                               admin_sem_empregado=False)

    except Exception as e:
        flash(f'Erro ao carregar página: {str(e)}', 'danger')
        return redirect(url_for('main.geinc_index'))


@teletrabalho_bp.route('/calendario/<mes_referencia>')
@login_required
def calendario(mes_referencia):
    """Calendário mensal de teletrabalho do usuário"""
    try:
        if not mes_referencia_valido(mes_referencia):
            flash('Mês de referência inválido.', 'warning')
            return redirect(url_for('teletrabalho.index'))

        usuario = Usuario.query.get(current_user.id)
        empregado = usuario.empregado

        if not empregado:
            flash('Você precisa estar vinculado a um empregado.', 'danger')
            return redirect(url_for('teletrabalho.index'))

        area = empregado.sgSuperintendencia
        tipo_area = 'superintendencia'

        limite, total_pessoas = calcular_limite_area(area, tipo_area)

        ano = int(mes_referencia[:4])
        mes = int(mes_referencia[4:])
        nome_mes = nome_mes_extenso(ano, mes)

        primeiro_dia = date(ano, mes, 1)
        primeiro_dia_grid = (primeiro_dia.weekday() + 1) % 7

        # Dias úteis (PAR_TB020) + nomes de feriado em 2 consultas
        info_dias = montar_info_dias_mes(ano, mes)

        # Teletrabalhos do mês nesta área (férias não entram)
        teletrabalhos = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_AREA == tipo_area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        dias_ocupados = {}
        for t in teletrabalhos:
            data_str = t.DATA_TELETRABALHO.strftime('%Y-%m-%d')
            dias_ocupados.setdefault(data_str, []).append({
                'usuario': t.usuario.NOME if t.usuario else 'Desconhecido',
                'id': t.ID
            })

        # Bloqueios do mês
        dias_bloqueados = {}
        for bloq in BloqueioDia.listar_bloqueios_mes(mes_referencia, area, tipo_area):
            dias_bloqueados[bloq.DATA_BLOQUEIO.strftime('%Y-%m-%d')] = {
                'motivo': bloq.MOTIVO,
                'bloqueado_por': bloq.bloqueador.NOME if bloq.bloqueador else 'Gestor'
            }

        # Férias do próprio usuário no mês (não pode marcar teletrabalho nesses dias)
        minhas_ferias = set(
            f.DATA_TELETRABALHO.strftime('%Y-%m-%d')
            for f in Teletrabalho.query.filter(
                Teletrabalho.USUARIO_ID == current_user.id,
                Teletrabalho.MES_REFERENCIA == mes_referencia,
                Teletrabalho.TIPO_MARCACAO == 'FERIAS',
                Teletrabalho.DELETED_AT.is_(None)
            ).all()
        )

        dias_calendario = []
        for data_atual in sorted(info_dias.keys()):
            data_str = data_atual.strftime('%Y-%m-%d')
            info = info_dias[data_atual]
            qtd_pessoas = len(dias_ocupados.get(data_str, []))
            bloqueio_info = dias_bloqueados.get(data_str)

            dias_calendario.append({
                'data': data_str,
                'dia': data_atual.day,
                'eh_util': info['eh_util'],
                'feriado': info['feriado'],
                'qtd_pessoas': qtd_pessoas,
                'limite': limite,
                'lotado': qtd_pessoas >= limite,
                'pessoas': dias_ocupados.get(data_str, []),
                'bloqueado': bloqueio_info is not None,
                'motivo_bloqueio': bloqueio_info['motivo'] if bloqueio_info else None,
                'bloqueado_por': bloqueio_info['bloqueado_por'] if bloqueio_info else None,
                'ferias': data_str in minhas_ferias
            })

        # Dias que o usuário já marcou neste mês
        meus_dias = Teletrabalho.query.filter(
            Teletrabalho.USUARIO_ID == current_user.id,
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()
        meus_dias_datas = [d.DATA_TELETRABALHO.strftime('%Y-%m-%d') for d in meus_dias]

        return render_template('teletrabalho/calendario.html',
                               dias=dias_calendario,
                               mes_referencia=mes_referencia,
                               nome_mes=nome_mes,
                               limite=limite,
                               total_pessoas=total_pessoas,
                               area=area,
                               tipo_area=tipo_area,
                               meus_dias=meus_dias_datas,
                               limite_dias_mes=LIMITE_DIAS_MES,
                               eh_gestor=eh_gestor_ou_admin(usuario),
                               pode_solicitar=(empregado is not None),
                               primeiro_dia_grid=primeiro_dia_grid,
                               periodos_disponiveis=gerar_opcoes_periodo())

    except Exception as e:
        flash(f'Erro ao carregar calendário: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


def validar_datas_teletrabalho(usuario_id, datas, mes_referencia, tipo_periodo, area, tipo_area, limite):
    """
    Validação ÚNICA usada pelo usuário comum e pelo gestor ao cadastrar teletrabalho.
    Retorna (True, None) se estiver tudo certo ou (False, mensagem).
    """
    if not datas:
        return False, 'Selecione pelo menos um dia.'

    if len(set(datas)) != len(datas):
        return False, 'Há datas repetidas na seleção.'

    # Todas as datas precisam ser do mês de referência
    for d in datas:
        if d.strftime('%Y%m') != mes_referencia:
            return False, f'A data {d.strftime("%d/%m/%Y")} não pertence ao mês selecionado.'

    if tipo_periodo not in ('TRES_CONSECUTIVOS', 'CINCO_DIAS_CORRIDOS'):
        return False, 'Selecione um tipo de período válido (3 consecutivos ou 5 corridos).'

    # Limite mensal (só conta teletrabalho, férias não)
    qtd_dias_mes = Teletrabalho.contar_dias_mes(usuario_id, mes_referencia)
    if qtd_dias_mes >= LIMITE_DIAS_MES:
        return False, f'O limite de {LIMITE_DIAS_MES} dias de teletrabalho no mês já foi atingido.'
    if len(datas) + qtd_dias_mes > LIMITE_DIAS_MES:
        return False, f'Só é possível marcar mais {LIMITE_DIAS_MES - qtd_dias_mes} dia(s) neste mês.'

    # Já marcado nesses dias?
    ja_marcados = Teletrabalho.datas_teletrabalho_usuario(usuario_id, datas)
    if ja_marcados:
        return False, 'Já existe teletrabalho marcado em: ' + ', '.join(d.strftime('%d/%m/%Y') for d in ja_marcados)

    # Conflito com férias
    em_ferias = Teletrabalho.datas_ferias_usuario(usuario_id, datas)
    if em_ferias:
        return False, 'Há férias marcadas em: ' + ', '.join(d.strftime('%d/%m/%Y') for d in em_ferias)

    # Regras do tipo de período
    if tipo_periodo == 'CINCO_DIAS_CORRIDOS':
        if len(datas) != 5:
            return False, 'Para "5 dias corridos" selecione exatamente 5 dias.'
        valido, msg = Teletrabalho.validar_cinco_dias_corridos(usuario_id, datas, mes_referencia)
    else:
        valido, msg = Teletrabalho.validar_tres_consecutivos(usuario_id, datas, mes_referencia)
    if not valido:
        return False, msg

    # Validações por dia
    for d in datas:
        if not eh_dia_util(d):
            return False, f'A data {d.strftime("%d/%m/%Y")} não é dia útil ({motivo_dia_nao_util(d)}).'

        bloqueado, bloqueio = BloqueioDia.dia_esta_bloqueado(d, area, tipo_area)
        if bloqueado:
            motivo = bloqueio.MOTIVO if bloqueio and bloqueio.MOTIVO else 'bloqueado pelo gestor'
            return False, f'A data {d.strftime("%d/%m/%Y")} está bloqueada: {motivo}'

        qtd_atual = Teletrabalho.contar_pessoas_dia(d, area, tipo_area)
        if qtd_atual >= limite:
            return False, f'Data {d.strftime("%d/%m/%Y")}: limite de {limite} pessoas atingido.'

    return True, None


@teletrabalho_bp.route('/solicitar', methods=['POST'])
@login_required
def solicitar():
    """Solicita dias de teletrabalho (usuário comum)."""
    mes_referencia = request.form.get('mes_referencia')
    destino_erro = (url_for('teletrabalho.calendario', mes_referencia=mes_referencia)
                    if mes_referencia_valido(mes_referencia) else url_for('teletrabalho.index'))
    try:
        usuario = Usuario.query.get(current_user.id)
        empregado = usuario.empregado

        if not empregado:
            flash('Você precisa estar vinculado a um empregado para solicitar teletrabalho.', 'danger')
            return redirect(url_for('teletrabalho.index'))

        if not mes_referencia_valido(mes_referencia):
            flash('Mês de referência inválido.', 'warning')
            return redirect(url_for('teletrabalho.index'))

        datas_str = request.form.getlist('datas[]')
        tipo_periodo = request.form.get('tipo_periodo')
        observacao = request.form.get('observacao', '')

        area = empregado.sgSuperintendencia
        tipo_area = 'superintendencia'
        limite, _ = calcular_limite_area(area, tipo_area)

        datas = [datetime.strptime(d, '%Y-%m-%d').date() for d in datas_str]

        valido, msg = validar_datas_teletrabalho(
            current_user.id, datas, mes_referencia, tipo_periodo, area, tipo_area, limite
        )
        if not valido:
            flash(msg, 'warning')
            return redirect(destino_erro)

        for data in datas:
            db.session.add(Teletrabalho(
                USUARIO_ID=current_user.id,
                DATA_TELETRABALHO=data,
                MES_REFERENCIA=mes_referencia,
                AREA=area,
                TIPO_AREA=tipo_area,
                STATUS='APROVADO',
                TIPO_PERIODO=tipo_periodo,
                TIPO_MARCACAO='TELETRABALHO',
                OBSERVACAO=observacao,
                APROVADO_POR=current_user.id,
                APROVADO_EM=datetime.now()
            ))

        db.session.commit()

        try:
            registrar_log(
                acao='criar',
                entidade='teletrabalho',
                entidade_id=0,
                descricao=f'Solicitação de {len(datas)} dia(s) de teletrabalho - {tipo_periodo} - '
                          + ', '.join(d.strftime('%d/%m/%Y') for d in sorted(datas))
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        flash(f'{len(datas)} dia(s) de teletrabalho solicitado(s) com sucesso!', 'success')
        return redirect(url_for('teletrabalho.calendario', mes_referencia=mes_referencia))

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao solicitar teletrabalho: {str(e)}', 'danger')
        return redirect(destino_erro)


def _requisicao_quer_json():
    """Chamadas via fetch (AJAX) recebem JSON; formulários normais recebem redirect."""
    return (request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            or request.is_json
            or 'application/json' in (request.headers.get('Accept') or ''))


@teletrabalho_bp.route('/cancelar/<int:id>', methods=['POST'])
@login_required
def cancelar(id):
    """Cancela um dia de teletrabalho (responde JSON quando chamado via AJAX)"""
    quer_json = _requisicao_quer_json()

    def _responder(sucesso, mensagem, status=200):
        if quer_json:
            corpo = {'sucesso': True, 'mensagem': mensagem} if sucesso else {'sucesso': False, 'erro': mensagem}
            return jsonify(corpo), status
        flash(mensagem, 'success' if sucesso else 'danger')
        return redirect(request.referrer or url_for('teletrabalho.index'))

    try:
        teletrabalho = Teletrabalho.query.get(id)
        if not teletrabalho or teletrabalho.DELETED_AT is not None:
            return _responder(False, 'Registro não encontrado.', 404)

        usuario = Usuario.query.get(current_user.id)
        eh_dono = teletrabalho.USUARIO_ID == current_user.id

        if not eh_dono and not eh_gestor_ou_admin(usuario):
            return _responder(False, 'Você não tem permissão para cancelar este teletrabalho.', 403)

        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        # Gerente só cancela da sua área (o próprio registro sempre pode)
        if not eh_dono and nivel_acesso == 'gerente':
            permitido, msg = gerente_pode_acessar_area(usuario, teletrabalho.AREA)
            if not permitido:
                return _responder(False, 'Você só pode cancelar teletrabalhos da sua área.', 403)

        data_cancelada = teletrabalho.DATA_TELETRABALHO
        usuario_nome = teletrabalho.usuario.NOME if teletrabalho.usuario else 'Usuário desconhecido'
        tipo = 'férias' if teletrabalho.TIPO_MARCACAO == 'FERIAS' else 'teletrabalho'

        # Soft delete
        teletrabalho.DELETED_AT = datetime.utcnow()
        db.session.commit()

        try:
            registrar_log(
                acao='excluir',
                entidade='teletrabalho',
                entidade_id=id,
                descricao=f'{nivel_acesso.upper()} cancelou {tipo} de {usuario_nome} em {data_cancelada.strftime("%d/%m/%Y")}'
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        return _responder(True, f'{tipo.capitalize()} cancelado com sucesso!')

    except Exception as e:
        db.session.rollback()
        return _responder(False, f'Erro ao cancelar teletrabalho: {str(e)}', 500)


@teletrabalho_bp.route('/relatorio')
@login_required
def relatorio():
    """Relatório de teletrabalho (admin e moderador)"""
    try:
        if not eh_admin_ou_moderador_perfil(Usuario.query.get(current_user.id)):
            flash('Você não tem permissão para acessar esta página.', 'danger')
            return redirect(url_for('teletrabalho.index'))

        mes_ref = request.args.get('mes_ref')
        area_filtro = request.args.get('area')

        query = db.session.query(
            Teletrabalho,
            Usuario
        ).join(
            Usuario, Teletrabalho.USUARIO_ID == Usuario.ID
        ).filter(
            Teletrabalho.DELETED_AT.is_(None)
        )

        if mes_ref:
            query = query.filter(Teletrabalho.MES_REFERENCIA == mes_ref)

        if area_filtro:
            query = query.filter(Teletrabalho.AREA == area_filtro)

        resultados = query.order_by(
            Teletrabalho.DATA_TELETRABALHO.desc()
        ).all()

        areas = obter_areas_disponiveis()
        periodos = gerar_opcoes_periodo()

        total_solicitacoes = len(resultados)
        # Teletrabalho e férias contados separadamente
        total_aprovadas = sum(
            1 for t, u in resultados
            if t.STATUS == 'APROVADO' and (t.TIPO_MARCACAO or 'TELETRABALHO') == 'TELETRABALHO'
        )
        total_ferias = sum(1 for t, u in resultados if t.TIPO_MARCACAO == 'FERIAS')

        return render_template('teletrabalho/relatorio.html',
                               resultados=resultados,
                               areas=areas,
                               periodos=periodos,
                               total_solicitacoes=total_solicitacoes,
                               total_aprovadas=total_aprovadas,
                               total_ferias=total_ferias,
                               mes_ref=mes_ref,
                               area_filtro=area_filtro)

    except Exception as e:
        flash(f'Erro ao gerar relatório: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


# Rotas Admin continuam as mesmas...
@teletrabalho_bp.route('/admin/cadastrar', methods=['GET'])
@login_required
def admin_cadastrar():
    """Formulário para admin/moderador/gerente cadastrar teletrabalho"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado. Apenas administradores, moderadores e gerentes.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        # Query base
        query = db.session.query(
            Usuario.ID,
            Usuario.NOME,
            Usuario.EMAIL,
            Empregado.sgSuperintendencia,
            Empregado.dsCargo
        ).join(
            Empregado, Usuario.FK_PESSOA == Empregado.pkPessoa
        ).filter(
            Usuario.ATIVO == True,
            Usuario.DELETED_AT.is_(None),
            Empregado.fkStatus == 1,
            Empregado.sgSuperintendencia.isnot(None)
        )

        # CORREÇÃO: Verificar nível de acesso
        # GERENTE (mesmo se moderador) vê apenas sua área
        # ADMIN e MODERADOR (não gerente) veem tudo
        if not pode_ver_todas_areas(usuario):
            # É gerente (mesmo se for moderador também)
            empregado_logado = usuario.empregado
            if empregado_logado and empregado_logado.sgSuperintendencia:
                query = query.filter(Empregado.sgSuperintendencia == empregado_logado.sgSuperintendencia)
            else:
                flash('Você não está vinculado a nenhuma superintendência.', 'warning')
                return redirect(url_for('teletrabalho.index'))

        usuarios = query.order_by(Usuario.NOME).all()

        lista_usuarios = []
        for u in usuarios:
            lista_usuarios.append({
                'id': u.ID,
                'nome': u.NOME,
                'email': u.EMAIL,
                'area': u.sgSuperintendencia,
                'cargo': u.dsCargo
            })

        periodos = gerar_opcoes_periodo()

        return render_template('teletrabalho/admin_cadastrar.html',
                               usuarios=lista_usuarios,
                               meses_disponiveis=periodos)

    except Exception as e:
        flash(f'Erro ao carregar página: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/admin/obter_calendario/<int:usuario_id>/<mes_referencia>')
@login_required
def admin_obter_calendario(usuario_id, mes_referencia):
    """Retorna dados do calendário para o gestor cadastrar teletrabalho (JSON)"""
    try:
        usuario_logado = Usuario.query.get(current_user.id)
        if not eh_gestor_ou_admin(usuario_logado):
            return jsonify({'erro': 'Acesso negado'}), 403

        if not mes_referencia_valido(mes_referencia):
            return jsonify({'erro': 'Mês de referência inválido'}), 400

        usuario = Usuario.query.get(usuario_id)
        if not usuario:
            return jsonify({'erro': 'Usuário não encontrado'}), 404

        empregado = usuario.empregado
        if not empregado:
            return jsonify({'erro': 'Usuário sem vínculo com empregado'}), 400

        area = empregado.sgSuperintendencia
        tipo_area = 'superintendencia'

        # Gerente só consulta pessoas da própria área
        permitido, msg = gerente_pode_acessar_area(usuario_logado, area)
        if not permitido:
            return jsonify({'erro': msg}), 403

        limite, total_pessoas = calcular_limite_area(area, tipo_area)

        ano = int(mes_referencia[:4])
        mes = int(mes_referencia[4:])
        primeiro_dia = date(ano, mes, 1)
        primeiro_dia_grid = (primeiro_dia.weekday() + 1) % 7

        info_dias = montar_info_dias_mes(ano, mes)

        teletrabalhos = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_AREA == tipo_area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        dias_ocupados = {}
        dias_usuario_marcados = set()
        for t in teletrabalhos:
            data_str = t.DATA_TELETRABALHO.strftime('%Y-%m-%d')
            ocup = dias_ocupados.setdefault(data_str, {'qtd': 0, 'usuarios': []})
            ocup['qtd'] += 1
            if t.usuario:
                ocup['usuarios'].append(t.usuario.NOME)
            if t.USUARIO_ID == usuario_id:
                dias_usuario_marcados.add(data_str)

        # Férias e bloqueios (dias que não podem ser escolhidos)
        ferias_usuario = set(
            f.DATA_TELETRABALHO.strftime('%Y-%m-%d')
            for f in Teletrabalho.query.filter(
                Teletrabalho.USUARIO_ID == usuario_id,
                Teletrabalho.MES_REFERENCIA == mes_referencia,
                Teletrabalho.TIPO_MARCACAO == 'FERIAS',
                Teletrabalho.DELETED_AT.is_(None)
            ).all()
        )
        bloqueios = {
            b.DATA_BLOQUEIO.strftime('%Y-%m-%d'): (b.MOTIVO or 'Bloqueado')
            for b in BloqueioDia.listar_bloqueios_mes(mes_referencia, area, tipo_area)
        }

        dias_calendario = []
        for data_atual in sorted(info_dias.keys()):
            data_str = data_atual.strftime('%Y-%m-%d')
            info = info_dias[data_atual]
            qtd_pessoas = dias_ocupados.get(data_str, {}).get('qtd', 0)
            bloqueado = data_str in bloqueios
            em_ferias = data_str in ferias_usuario

            # Para a tela, dia bloqueado ou de férias se comporta como "não disponível"
            feriado_texto = info['feriado']
            if bloqueado:
                feriado_texto = f"Bloqueado: {bloqueios[data_str]}"
            elif em_ferias:
                feriado_texto = 'Férias'

            dias_calendario.append({
                'data': data_str,
                'dia': data_atual.day,
                'eh_util': info['eh_util'] and not bloqueado and not em_ferias,
                'feriado': feriado_texto,
                'qtd_pessoas': qtd_pessoas,
                'limite': limite,
                'lotado': qtd_pessoas >= limite,
                'ja_marcado': data_str in dias_usuario_marcados,
                'bloqueado': bloqueado,
                'ferias': em_ferias,
                'usuarios': dias_ocupados.get(data_str, {}).get('usuarios', [])
            })

        return jsonify({
            'sucesso': True,
            'dias': dias_calendario,
            'area': area,
            'limite': limite,
            'total_pessoas': total_pessoas,
            'dias_marcados': len(dias_usuario_marcados),
            'limite_dias_mes': LIMITE_DIAS_MES,
            'primeiro_dia_grid': primeiro_dia_grid
        })

    except Exception as e:
        print(f"[ERRO] admin_obter_calendario: {str(e)}")
        import traceback
        traceback.print_exc()
        return jsonify({'erro': f'Erro ao carregar calendário: {str(e)}'}), 500


@teletrabalho_bp.route('/admin/cadastrar', methods=['POST'])
@login_required
def admin_cadastrar_post():
    """Admin/Moderador/Gerente cadastra teletrabalho para outro usuário."""
    usuario_logado = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario_logado):
        flash('Acesso negado. Apenas administradores, moderadores e gerentes.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        usuario_id = int(request.form.get('usuario_id'))
        datas_str = request.form.getlist('datas[]')
        mes_referencia = request.form.get('mes_referencia')
        tipo_periodo = request.form.get('tipo_periodo')
        observacao = request.form.get('observacao', '')

        if not mes_referencia_valido(mes_referencia):
            flash('Mês de referência inválido.', 'warning')
            return redirect(url_for('teletrabalho.admin_cadastrar'))

        usuario = Usuario.query.get(usuario_id)
        if not usuario or not usuario.empregado:
            flash('Usuário não encontrado ou sem vínculo com empregado.', 'danger')
            return redirect(url_for('teletrabalho.admin_cadastrar'))

        area = usuario.empregado.sgSuperintendencia
        tipo_area = 'superintendencia'

        # Gerente só cadastra para a própria área (validação no back, não só na tela)
        permitido, msg = gerente_pode_acessar_area(usuario_logado, area)
        if not permitido:
            flash(msg, 'danger')
            return redirect(url_for('teletrabalho.admin_cadastrar'))

        limite, _ = calcular_limite_area(area, tipo_area)
        datas = [datetime.strptime(d, '%Y-%m-%d').date() for d in datas_str]

        valido, msg = validar_datas_teletrabalho(
            usuario_id, datas, mes_referencia, tipo_periodo, area, tipo_area, limite
        )
        if not valido:
            flash(f'{usuario.NOME}: {msg}', 'warning')
            return redirect(url_for('teletrabalho.admin_cadastrar'))

        tipo_cadastrador = verificar_nivel_acesso_teletrabalho(usuario_logado).upper()

        for data in datas:
            db.session.add(Teletrabalho(
                USUARIO_ID=usuario_id,
                DATA_TELETRABALHO=data,
                MES_REFERENCIA=mes_referencia,
                AREA=area,
                TIPO_AREA=tipo_area,
                STATUS='APROVADO',
                TIPO_PERIODO=tipo_periodo,
                TIPO_MARCACAO='TELETRABALHO',
                OBSERVACAO=f'[{tipo_cadastrador}] {observacao}' if observacao else f'[{tipo_cadastrador}] Cadastrado por {tipo_cadastrador.lower()}',
                APROVADO_POR=current_user.id,
                APROVADO_EM=datetime.now()
            ))

        db.session.commit()

        try:
            registrar_log(
                acao='criar',
                entidade='teletrabalho',
                entidade_id=0,
                descricao=f'{tipo_cadastrador} cadastrou {len(datas)} dia(s) de teletrabalho para {usuario.NOME} ({tipo_periodo})'
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        flash(f'{len(datas)} dia(s) cadastrado(s) para {usuario.NOME} com sucesso!', 'success')
        return redirect(url_for('teletrabalho.admin_cadastrar'))

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao cadastrar: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.admin_cadastrar'))


@teletrabalho_bp.route('/config/area', methods=['GET', 'POST'])
@login_required
def config_area():
    """Configuração da área - criar/editar"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado. Apenas gestores podem configurar.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        empregado = usuario.empregado

        # Admin pode escolher área, gerente só sua área
        if current_user.perfil == 'admin':
            area_param = request.args.get('area')
            tipo_area_param = request.args.get('tipo_area', 'superintendencia')

            if area_param:
                area = area_param
                tipo_area = tipo_area_param
            elif empregado:
                area = empregado.sgSuperintendencia
                tipo_area = 'superintendencia'
            else:
                # Admin sem empregado - mostrar seletor
                areas = obter_areas_disponiveis()
                return render_template('teletrabalho/config_area.html',
                                       config=None,
                                       area=None,
                                       tipo_area=None,
                                       areas_disponiveis=areas,
                                       mostrar_seletor=True)
        else:
            # Gerente/Moderador - só sua área
            if not empregado:
                flash('Usuário sem vínculo com empregado.', 'danger')
                return redirect(url_for('teletrabalho.index'))

            area = empregado.sgSuperintendencia
            tipo_area = 'superintendencia'

        if request.method == 'POST':
            qtd_pessoas = int(request.form.get('qtd_pessoas'))
            percentual = float(request.form.get('percentual', 30.0))

            if qtd_pessoas < 1:
                flash('Quantidade deve ser maior que zero.', 'warning')
                return redirect(url_for('teletrabalho.config_area', area=area, tipo_area=tipo_area))

            if percentual < 1 or percentual > 100:
                flash('Percentual deve estar entre 1 e 100.', 'warning')
                return redirect(url_for('teletrabalho.config_area', area=area, tipo_area=tipo_area))

            # Buscar config existente
            from app.models.teletrabalho import ConfigAreaTeletrabalho

            config = ConfigAreaTeletrabalho.query.filter_by(
                AREA=area,
                TIPO_AREA=tipo_area,
                DELETED_AT=None
            ).first()

            if config:
                # Atualizar
                config.QTD_TOTAL_PESSOAS = qtd_pessoas
                config.PERCENTUAL_LIMITE = percentual
                config.UPDATED_AT = datetime.utcnow()
                acao = 'atualizada'
            else:
                # Criar
                config = ConfigAreaTeletrabalho(
                    AREA=area,
                    TIPO_AREA=tipo_area,
                    QTD_TOTAL_PESSOAS=qtd_pessoas,
                    PERCENTUAL_LIMITE=percentual,
                    GESTOR_ID=current_user.id
                )
                db.session.add(config)
                acao = 'criada'

            registrar_log(
                acao='editar' if acao == 'atualizada' else 'criar',
                entidade='config_area_teletrabalho',
                entidade_id=config.ID if config.ID else 0,
                descricao=f'Configuração da área {area} {acao}: {qtd_pessoas} pessoas, {percentual}%'
            )

            db.session.commit()
            flash(f'Configuração {acao} com sucesso!', 'success')
            return redirect(url_for('teletrabalho.config_area', area=area, tipo_area=tipo_area))

        # GET - buscar config
        from app.models.teletrabalho import ConfigAreaTeletrabalho

        config = ConfigAreaTeletrabalho.query.filter_by(
            AREA=area,
            TIPO_AREA=tipo_area,
            DELETED_AT=None
        ).first()

        # Contar pessoas reais na área
        qtd_real = Empregado.query.filter(
            Empregado.sgSuperintendencia == area,
            Empregado.fkStatus == 1
        ).count()

        return render_template('teletrabalho/config_area.html',
                               config=config,
                               area=area,
                               tipo_area=tipo_area,
                               qtd_real=qtd_real,
                               areas_disponiveis=None,
                               mostrar_seletor=False)

    except Exception as e:
        db.session.rollback()
        flash(f'Erro: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/config/listar')
@login_required
def config_listar():
    """Lista todas as configurações de áreas (admin e moderador)"""
    if not eh_admin_ou_moderador_perfil(Usuario.query.get(current_user.id)):
        flash('Acesso negado.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        from app.models.teletrabalho import ConfigAreaTeletrabalho

        configs = ConfigAreaTeletrabalho.query.filter(
            ConfigAreaTeletrabalho.DELETED_AT.is_(None)
        ).order_by(ConfigAreaTeletrabalho.AREA).all()

        # Buscar áreas sem config
        areas_com_config = [c.AREA for c in configs]

        todas_areas = db.session.query(
            Empregado.sgSuperintendencia,
            func.count(Empregado.pkPessoa).label('qtd')
        ).filter(
            Empregado.sgSuperintendencia.isnot(None),
            Empregado.sgSuperintendencia != '',
            Empregado.fkStatus == 1
        ).group_by(Empregado.sgSuperintendencia).all()

        areas_sem_config = [
            {'area': area, 'qtd': qtd}
            for area, qtd in todas_areas
            if area not in areas_com_config
        ]

        return render_template('teletrabalho/config_listar.html',
                               configs=configs,
                               areas_sem_config=areas_sem_config)

    except Exception as e:
        flash(f'Erro: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/config/excluir/<int:id>', methods=['POST'])
@login_required
def config_excluir(id):
    """Excluir configuração de área (admin e moderador)"""
    if not eh_admin_ou_moderador_perfil(Usuario.query.get(current_user.id)):
        flash('Acesso negado.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        from app.models.teletrabalho import ConfigAreaTeletrabalho

        config = ConfigAreaTeletrabalho.query.get_or_404(id)
        config.DELETED_AT = datetime.utcnow()

        registrar_log(
            acao='excluir',
            entidade='config_area_teletrabalho',
            entidade_id=id,
            descricao=f'Configuração da área {config.AREA} excluída'
        )

        db.session.commit()
        flash('Configuração excluída.', 'success')

    except Exception as e:
        db.session.rollback()
        flash(f'Erro: {str(e)}', 'danger')

    return redirect(url_for('teletrabalho.config_listar'))


@teletrabalho_bp.route('/admin/sortear', methods=['GET'])
@login_required
def admin_sortear_form():
    """Formulário para sortear teletrabalho automaticamente"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado. Apenas gestores e admins.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        # CORREÇÃO: Gerente vê apenas sua área, Admin/Moderador não-gerente veem tudo
        if pode_ver_todas_areas(usuario):
            # Admin ou Moderador (não gerente) - vê todas
            areas = db.session.query(
                Empregado.sgSuperintendencia,
                func.count(Empregado.pkPessoa).label('qtd')
            ).filter(
                Empregado.sgSuperintendencia.isnot(None),
                Empregado.fkStatus == 1
            ).group_by(Empregado.sgSuperintendencia).all()
        else:
            # Gerente (mesmo se for moderador também) - vê apenas sua área
            if usuario.empregado and usuario.empregado.sgSuperintendencia:
                area = usuario.empregado.sgSuperintendencia
                qtd = Empregado.query.filter(
                    Empregado.sgSuperintendencia == area,
                    Empregado.fkStatus == 1
                ).count()
                areas = [(area, qtd)]
            else:
                flash('Você não está vinculado a nenhuma área.', 'warning')
                return redirect(url_for('teletrabalho.index'))

        areas_disponiveis = [{'area': a[0], 'qtd': a[1]} for a in areas]
        periodos = gerar_opcoes_periodo()

        return render_template('teletrabalho/admin_sortear.html',
                               areas=areas_disponiveis,
                               periodos=periodos)

    except Exception as e:
        flash(f'Erro: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))

@teletrabalho_bp.route('/admin/sortear', methods=['POST'])
@login_required
def admin_sortear_processar():
    """Processa o sorteio automático de teletrabalho"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        area = request.form.get('area')
        mes_referencia = request.form.get('mes_referencia')
        # A quantidade de dias segue a regra do sistema (LIMITE_DIAS_MES)
        qtd_dias = LIMITE_DIAS_MES

        if not area or not mes_referencia_valido(mes_referencia):
            flash('Preencha todos os campos.', 'warning')
            return redirect(url_for('teletrabalho.admin_sortear_form'))

        # Gerente só sorteia a própria área (validação no back)
        permitido, msg_permissao = gerente_pode_acessar_area(usuario, area)
        if not permitido:
            flash(msg_permissao, 'danger')
            return redirect(url_for('teletrabalho.admin_sortear_form'))

        resultado = sortear_teletrabalho_automatico(area, mes_referencia, qtd_dias, usuario.ID)

        if resultado['sucesso']:
            msg = (
                f"✅ Sorteio concluído! "
                f"{resultado['total_sorteados']}/{resultado['total_elegiveis']} "
                f"pessoas sorteadas. Total: {resultado['total_dias']} dias."
            )

            if resultado.get('removidos_anterior', 0) > 0:
                msg += f" | Anterior removido: {resultado['removidos_anterior']} registros."

            if resultado.get('excluidos_cargo', 0) > 0:
                msg += f" | Excluídos (cargo/gerente): {resultado['excluidos_cargo']}."

            flash(msg, 'success')

            for aviso in resultado.get('avisos', []):
                flash(f"⚠️ {aviso}", 'warning')

            registrar_log(
                acao='criar',
                entidade='sorteio_teletrabalho',
                entidade_id=0,
                descricao=(
                    f'Sorteio automático: {area} - {mes_referencia} - '
                    f'{resultado["total_sorteados"]} pessoas - '
                    f'{resultado["total_dias"]} dias'
                )
            )
        else:
            flash(f"❌ Erro no sorteio: {resultado['erro']}", 'danger')

        return redirect(url_for('teletrabalho.admin_sortear_form'))

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao processar sorteio: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.admin_sortear_form'))


def sortear_teletrabalho_automatico(area, mes_referencia, qtd_dias_por_pessoa, admin_id):
    """
    Sorteia teletrabalho com as regras atuais.

    REGRAS:
    - Todos os usuários elegíveis recebem 2 blocos de até 3 dias úteis
      consecutivos em semanas diferentes (total máximo: 6 dias no mês).
    - Quem já tem cadastro MANUAL no mês: os dias e as semanas manuais contam
      como bloco já usado (não ganha dia repetido nem passa de 6 dias).
      Quem está no modo "5 dias corridos" ou já tem 6 dias fica fora do sorteio.
    - Gerentes são excluídos do sorteio (só cadastro manual).
    - Estagiários e Superintendentes são excluídos.
    - Respeita o limite diário de 30% (calculado pela config da área).
    - Usa tabela PAR_TB020_CALENDARIO como fonte definitiva de dias úteis.
    - Se repetir o sorteio, apaga o anterior antes.
    - Round-robin: 1º bloco para todos, depois 2º bloco para todos.
    - Fallback: tenta 3 dias, depois 2, depois 1 por bloco.
    """
    import random
    from datetime import datetime, timedelta

    try:
        ano = int(mes_referencia[:4])
        mes = int(mes_referencia[4:])

        primeiro_dia = date(ano, mes, 1)
        ultimo_dia = date(ano, mes, calendar.monthrange(ano, mes)[1])

        # ====================================================================
        # CARREGAR DIAS ÚTEIS DA TABELA PAR_TB020_CALENDARIO
        # ====================================================================
        dias_uteis_set, dias_nao_uteis_set = Calendario.carregar_dias_uteis_mes(ano, mes)

        if not dias_uteis_set:
            print(f"[SORTEIO] AVISO: PAR_TB020_CALENDARIO sem dados para {mes}/{ano}. Usando fallback.")
            dias_uteis_set = set()
            data_check = primeiro_dia
            while data_check <= ultimo_dia:
                if Feriado.eh_dia_util(data_check):
                    dias_uteis_set.add(data_check)
                data_check += timedelta(days=1)

        print(f"[SORTEIO] Dias úteis no mês {mes}/{ano}: {len(dias_uteis_set)}")

        # Log dos feriados que caem em dia de semana
        nomes_wd = {0: 'SEG', 1: 'TER', 2: 'QUA', 3: 'QUI', 4: 'SEX', 5: 'SAB', 6: 'DOM'}
        if dias_nao_uteis_set:
            for d in sorted(dias_nao_uteis_set):
                if d.weekday() < 5:
                    print(f"[SORTEIO] FERIADO: {d.strftime('%d/%m/%Y')} ({nomes_wd.get(d.weekday())})")

        # ====================================================================
        # APAGAR SORTEIO ANTERIOR (soft delete)
        # ====================================================================
        registros_antigos = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.OBSERVACAO.like('[[]SORTEIO_AUTO]%'),
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        registros_antigos_v1 = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.OBSERVACAO.like('[[]SORTEIO AUTO]%'),
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        todos_antigos = registros_antigos + registros_antigos_v1
        qtd_removidos = len(todos_antigos)

        for reg in todos_antigos:
            reg.DELETED_AT = datetime.now()
            reg.STATUS = 'CANCELADO'

        if qtd_removidos > 0:
            db.session.flush()
            print(f"[SORTEIO] Removidos {qtd_removidos} registros do sorteio anterior")

        # ====================================================================
        # BUSCAR TODAS AS PESSOAS DA ÁREA
        # ====================================================================
        usuarios_query = db.session.query(Usuario, Empregado).join(
            Empregado, Usuario.FK_PESSOA == Empregado.pkPessoa
        ).filter(
            Usuario.ATIVO == True,
            Usuario.DELETED_AT.is_(None),
            Empregado.fkStatus == 1,
            Empregado.sgSuperintendencia == area
        ).all()

        # ====================================================================
        # CLASSIFICAR CADA PESSOA
        # Log detalhado para diagnóstico de quem entra e quem sai
        # ====================================================================
        usuarios_elegiveis = []
        excluidos_cargo = []

        print(f"[SORTEIO] === CLASSIFICAÇÃO DE PESSOAS ({len(usuarios_query)} encontradas na área {area}) ===")

        for usuario, empregado in usuarios_query:
            cargo = (empregado.dsCargo or '').strip().upper()
            nome = usuario.NOME

            # ✅ REGRA 1: Excluir ESTAGIÁRIO (verificação exata no início do cargo)
            if 'ESTAGIARIO' in cargo or 'ESTAGIÁRIO' in cargo:
                motivo = f"Cargo excluído: {cargo}"
                excluidos_cargo.append(f"{nome} ({cargo}) - {motivo}")
                print(f"[SORTEIO]   ❌ {nome} | Cargo: {cargo} | Motivo: {motivo}")
                continue

            # ✅ REGRA 2: Excluir SUPERINTENDENTE
            if 'SUPERINTENDENTE' in cargo:
                motivo = f"Cargo excluído: {cargo}"
                excluidos_cargo.append(f"{nome} ({cargo}) - {motivo}")
                print(f"[SORTEIO]   ❌ {nome} | Cargo: {cargo} | Motivo: {motivo}")
                continue

            # ✅ REGRA 3: Excluir GERENTE (só o cargo que COMEÇA com GERENTE)
            # Isso evita excluir "ANALISTA DA GERÊNCIA" ou "SUBGERENTE"
            # Cargos excluídos: "GERENTE", "GERENTE DE ...", "GERENTE-EXECUTIVO"
            # Cargos NÃO excluídos: "SUBGERENTE", "ANALISTA DA GERÊNCIA"
            if cargo.startswith('GERENTE'):
                motivo = "Gerente (só cadastro manual)"
                excluidos_cargo.append(f"{nome} ({cargo}) - {motivo}")
                print(f"[SORTEIO]   ⚠️ {nome} | Cargo: {cargo} | Motivo: {motivo}")
                continue

            # ✅ ELEGÍVEL
            usuarios_elegiveis.append(usuario)
            print(f"[SORTEIO]   ✅ {nome} | Cargo: {cargo} | ELEGÍVEL")

        print(f"[SORTEIO] Resultado: {len(usuarios_elegiveis)} elegíveis, {len(excluidos_cargo)} excluídos")

        if not usuarios_elegiveis:
            return {'sucesso': False, 'erro': 'Nenhum usuário elegível encontrado'}

        # ====================================================================
        # BUSCAR FÉRIAS DO MÊS
        # ====================================================================
        ferias_mes = {}
        ferias_query = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_MARCACAO == 'FERIAS',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()
        for feria in ferias_query:
            ferias_mes.setdefault(feria.USUARIO_ID, []).append(feria.DATA_TELETRABALHO)

        if ferias_mes:
            print(f"[SORTEIO] Pessoas com férias no mês: {len(ferias_mes)}")

        # ====================================================================
        # BUSCAR BLOQUEIOS DO MÊS
        # ====================================================================
        bloqueios_mes = []
        bloqueios_query = BloqueioDia.query.filter(
            BloqueioDia.MES_REFERENCIA == mes_referencia,
            BloqueioDia.AREA == area,
            BloqueioDia.DELETED_AT.is_(None)
        ).all()
        for bloqueio in bloqueios_query:
            bloqueios_mes.append(bloqueio.DATA_BLOQUEIO)

        print(f"[SORTEIO] Bloqueios: {len(bloqueios_mes)}")

        # ====================================================================
        # ORGANIZAR DIAS ÚTEIS POR SEMANA ISO
        # ====================================================================
        semanas = {}
        data_atual = primeiro_dia
        while data_atual <= ultimo_dia:
            if data_atual in dias_uteis_set and data_atual not in bloqueios_mes:
                ano_iso, semana_iso, _ = data_atual.isocalendar()
                chave = (ano_iso, semana_iso)
                dia_semana = data_atual.weekday()
                semanas.setdefault(chave, {}).setdefault(dia_semana, []).append(data_atual)
            data_atual += timedelta(days=1)

        # Log das semanas
        for chave_sem, dias_sem in sorted(semanas.items()):
            dias_str = ', '.join([
                f"{nomes_wd.get(wd, '?')}({d.strftime('%d/%m')})"
                for wd, datas in sorted(dias_sem.items())
                for d in datas
            ])
            print(f"[SORTEIO] Semana ISO {chave_sem}: {dias_str}")

        # ====================================================================
        # LIMITE DIÁRIO: USA calcular_limite_area() (config da área)
        # ====================================================================
        limite_diario, total_pessoas_area = calcular_limite_area(area, 'superintendencia')
        print(f"[SORTEIO] Limite diário: {limite_diario} (config da área: {total_pessoas_area} pessoas)")

        # ====================================================================
        # OCUPAÇÃO: INICIALIZAR COM CADASTROS MANUAIS JÁ EXISTENTES
        # ====================================================================
        ocupacao_por_dia = {}
        data_atual = primeiro_dia
        while data_atual <= ultimo_dia:
            if data_atual in dias_uteis_set and data_atual not in bloqueios_mes:
                ocupacao_por_dia[data_atual] = 0
            data_atual += timedelta(days=1)

        cadastros_manuais = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None),
            ~Teletrabalho.OBSERVACAO.like('[[]SORTEIO_AUTO]%'),
            ~Teletrabalho.OBSERVACAO.like('[[]SORTEIO AUTO]%')
        ).all()

        # Cadastros manuais por pessoa: datas, semanas ISO e se é modo 5 corridos
        manuais_por_usuario = {}
        for cadastro in cadastros_manuais:
            if cadastro.DATA_TELETRABALHO in ocupacao_por_dia:
                ocupacao_por_dia[cadastro.DATA_TELETRABALHO] += 1
            info_manual = manuais_por_usuario.setdefault(
                cadastro.USUARIO_ID, {'datas': set(), 'semanas': set(), 'cinco_corridos': False}
            )
            info_manual['datas'].add(cadastro.DATA_TELETRABALHO)
            ano_iso_m, semana_iso_m, _ = cadastro.DATA_TELETRABALHO.isocalendar()
            info_manual['semanas'].add((ano_iso_m, semana_iso_m))
            if cadastro.TIPO_PERIODO == 'CINCO_DIAS_CORRIDOS':
                info_manual['cinco_corridos'] = True

        dias_com_manual = {k: v for k, v in ocupacao_por_dia.items() if v > 0}
        if dias_com_manual:
            print(f"[SORTEIO] Cadastros manuais pré-existentes em {len(dias_com_manual)} dia(s):")
            for d_manual, q_manual in sorted(dias_com_manual.items()):
                print(f"  {d_manual.strftime('%d/%m/%Y')}: {q_manual}/{limite_diario}")

        # ====================================================================
        # ROUND-ROBIN: 2 PASSADAS
        # Passo 1: 1 bloco para CADA pessoa (embaralhado)
        # Passo 2: 2º bloco para CADA pessoa (re-embaralhado, semana diferente)
        # ====================================================================
        dias_por_usuario = {}
        semana_por_usuario = {}
        avisos = []

        # Quantos blocos cada pessoa ainda pode receber (2 menos as semanas manuais)
        blocos_restantes = {}
        for usuario in usuarios_elegiveis:
            manual = manuais_por_usuario.get(usuario.ID)
            if not manual:
                blocos_restantes[usuario.ID] = 2
                continue
            if manual['cinco_corridos'] or len(manual['datas']) >= qtd_dias_por_pessoa:
                blocos_restantes[usuario.ID] = 0
                avisos.append(f"{usuario.NOME}: já possui cadastro manual completo no mês (não sorteado)")
            else:
                blocos_restantes[usuario.ID] = max(0, 2 - len(manual['semanas']))

        def _datas_excluir(usuario_id):
            manual = manuais_por_usuario.get(usuario_id, {})
            return set(ferias_mes.get(usuario_id, [])) | set(bloqueios_mes) | set(manual.get('datas', set()))

        # ---- PASSO 1: 1º bloco para cada ----
        ordem_passo1 = [u for u in usuarios_elegiveis if blocos_restantes.get(u.ID, 0) >= 1]
        random.shuffle(ordem_passo1)

        print(f"[SORTEIO] === PASSO 1: 1º bloco para {len(ordem_passo1)} pessoas ===")

        for usuario in ordem_passo1:
            dias_excluir = list(_datas_excluir(usuario.ID))
            semanas_manuais = list(manuais_por_usuario.get(usuario.ID, {}).get('semanas', set()))

            bloco, chave_semana = sortear_um_bloco_consecutivo(
                semanas, ocupacao_por_dia, limite_diario,
                excluir_datas=dias_excluir,
                semanas_usadas=semanas_manuais
            )

            if bloco:
                dias_por_usuario[usuario.ID] = list(bloco)
                semana_por_usuario[usuario.ID] = semanas_manuais + [chave_semana]
                for dia in bloco:
                    ocupacao_por_dia[dia] = ocupacao_por_dia.get(dia, 0) + 1
                dias_str = ', '.join([d.strftime('%d/%m') for d in bloco])
                print(f"[SORTEIO] P1 ✅ {usuario.NOME}: {len(bloco)} dia(s) [{dias_str}] semana {chave_semana}")
            else:
                dias_por_usuario[usuario.ID] = []
                semana_por_usuario[usuario.ID] = semanas_manuais
                avisos.append(f"{usuario.NOME}: Nenhum bloco disponível no 1º passo")
                print(f"[SORTEIO] P1 ❌ {usuario.NOME}: SEM BLOCO DISPONÍVEL")

        # ---- PASSO 2: 2º bloco para cada (semana diferente) ----
        ordem_passo2 = [u for u in usuarios_elegiveis if blocos_restantes.get(u.ID, 0) >= 2]
        random.shuffle(ordem_passo2)

        print(f"[SORTEIO] === PASSO 2: 2º bloco para {len(ordem_passo2)} pessoas ===")

        for usuario in ordem_passo2:
            dias_excluir = list(_datas_excluir(usuario.ID))

            semanas_ja_usadas = semana_por_usuario.get(usuario.ID, [])

            bloco, chave_semana = sortear_um_bloco_consecutivo(
                semanas, ocupacao_por_dia, limite_diario,
                excluir_datas=dias_excluir,
                semanas_usadas=semanas_ja_usadas
            )

            if bloco:
                dias_por_usuario.setdefault(usuario.ID, []).extend(bloco)
                semana_por_usuario.setdefault(usuario.ID, [])
                semana_por_usuario[usuario.ID].append(chave_semana)
                for dia in bloco:
                    ocupacao_por_dia[dia] = ocupacao_por_dia.get(dia, 0) + 1
                dias_str = ', '.join([d.strftime('%d/%m') for d in bloco])
                print(f"[SORTEIO] P2 ✅ {usuario.NOME}: +{len(bloco)} dia(s) [{dias_str}] semana {chave_semana}")
            else:
                qtd_atual = len(dias_por_usuario.get(usuario.ID, []))
                avisos.append(
                    f"{usuario.NOME}: {qtd_atual} dia(s) total (sem semana para 2º bloco)"
                )
                print(f"[SORTEIO] P2 ⚠️ {usuario.NOME}: SEM 2º BLOCO (ficou com {qtd_atual} dias)")

        # ====================================================================
        # SALVAR NO BANCO
        # ====================================================================
        total_dias_cadastrados = 0
        pessoas_com_dias = 0

        for usuario_id, dias in dias_por_usuario.items():
            if not dias:
                continue
            pessoas_com_dias += 1
            for dia in dias:
                teletrabalho = Teletrabalho(
                    USUARIO_ID=usuario_id,
                    DATA_TELETRABALHO=dia,
                    MES_REFERENCIA=mes_referencia,
                    AREA=area,
                    TIPO_AREA='superintendencia',
                    STATUS='APROVADO',
                    TIPO_PERIODO='TRES_CONSECUTIVOS',
                    TIPO_MARCACAO='TELETRABALHO',
                    OBSERVACAO=f'[SORTEIO_AUTO] {datetime.now().strftime("%d/%m/%Y %H:%M")}',
                    APROVADO_POR=admin_id,
                    APROVADO_EM=datetime.now()
                )
                db.session.add(teletrabalho)
                total_dias_cadastrados += 1

        db.session.commit()

        # ====================================================================
        # LOG FINAL: OCUPAÇÃO POR DIA E DISTRIBUIÇÃO POR PESSOA
        # ====================================================================
        print(f"[SORTEIO] === OCUPAÇÃO FINAL POR DIA ===")
        for dia_ocp in sorted(ocupacao_por_dia.keys()):
            qtd = ocupacao_por_dia[dia_ocp]
            if qtd > 0:
                wd_nome = nomes_wd.get(dia_ocp.weekday(), '?')
                status = "⚠️ LOTADO" if qtd >= limite_diario else ""
                print(f"  {dia_ocp.strftime('%d/%m/%Y')} ({wd_nome}): {qtd}/{limite_diario} {status}")

        print(f"[SORTEIO] === DISTRIBUIÇÃO POR PESSOA ===")
        for uid, dias in sorted(dias_por_usuario.items(), key=lambda x: len(x[1]), reverse=True):
            nome_user = next((u.NOME for u in usuarios_elegiveis if u.ID == uid), f"ID={uid}")
            dias_str = ', '.join([d.strftime('%d/%m') for d in sorted(dias)])
            print(f"  {nome_user}: {len(dias)} dia(s) [{dias_str}]")

        return {
            'sucesso': True,
            'total_sorteados': pessoas_com_dias,
            'total_dias': total_dias_cadastrados,
            'total_elegiveis': len(usuarios_elegiveis),
            'excluidos_cargo': len(excluidos_cargo),
            'removidos_anterior': qtd_removidos,
            'avisos': avisos
        }

    except Exception as e:
        db.session.rollback()
        print(f"[SORTEIO] ERRO: {e}")
        import traceback
        traceback.print_exc()
        return {'sucesso': False, 'erro': str(e)}


def sortear_um_bloco_consecutivo(semanas, ocupacao, limite, excluir_datas=None, semanas_usadas=None):
    """
    Sorteia UM bloco de até 3 dias úteis consecutivos em uma semana disponível.

    LÓGICA COM FALLBACK:
    1. Tenta alocar 3 dias consecutivos (SEG-TER-QUA, TER-QUA-QUI, QUA-QUI-SEX)
    2. Se não conseguir 3, tenta 2 dias consecutivos (SEG-TER, TER-QUA, QUA-QUI, QUI-SEX)
    3. Se não conseguir 2, tenta 1 dia isolado (qualquer dia útil da semana)

    :param semanas: dict {(ano_iso, semana_iso): {weekday: [datas]}}
    :param ocupacao: dict {data: qtd_pessoas_ja_alocadas}
    :param limite: int (limite diário 30%)
    :param excluir_datas: lista de datas a excluir (férias, bloqueios)
    :param semanas_usadas: lista de chaves de semana já usadas por esse usuário
    :return: (lista_de_datas_do_bloco, chave_semana) ou ([], None)
    """
    import random

    if excluir_datas is None:
        excluir_datas = []
    if semanas_usadas is None:
        semanas_usadas = []

    padroes_3 = [
        [0, 1, 2],  # SEG-TER-QUA
        [1, 2, 3],  # TER-QUA-QUI
        [2, 3, 4],  # QUA-QUI-SEX
    ]
    padroes_2 = [
        [0, 1],  # SEG-TER
        [1, 2],  # TER-QUA
        [2, 3],  # QUA-QUI
        [3, 4],  # QUI-SEX
    ]
    padroes_1 = [
        [0],  # SEG
        [1],  # TER
        [2],  # QUA
        [3],  # QUI
        [4],  # SEX
    ]

    semanas_candidatas = [s for s in semanas.keys() if s not in semanas_usadas]
    random.shuffle(semanas_candidatas)

    for chave_semana in semanas_candidatas:
        dias_da_semana = semanas[chave_semana]

        for grupo_padroes in [padroes_3, padroes_2, padroes_1]:
            padroes_embaralhados = grupo_padroes.copy()
            random.shuffle(padroes_embaralhados)

            for padrao in padroes_embaralhados:
                dias_bloco = []
                valido = True

                for wd in padrao:
                    candidatos = dias_da_semana.get(wd, [])
                    candidatos_ok = [
                        d for d in candidatos
                        if ocupacao.get(d, 0) < limite
                        and d not in excluir_datas
                    ]
                    if not candidatos_ok:
                        valido = False
                        break
                    dias_bloco.append(candidatos_ok[0])

                if valido and len(dias_bloco) == len(padrao):
                    return sorted(dias_bloco), chave_semana

    return [], None

@teletrabalho_bp.route('/visualizacao-geral')
@login_required
def visualizacao_geral():
    """Visualização consolidada de teletrabalho da área"""
    try:
        usuario = Usuario.query.get(current_user.id)

        # Pegar parâmetros
        mes_ref = request.args.get('mes_ref')
        area_filtro = request.args.get('area')

        # Se não passou mês (ou veio inválido), usa o atual
        if not mes_referencia_valido(mes_ref):
            mes_ref = date.today().strftime('%Y%m')

        # DEFINIR ÁREA baseado no nível de acesso
        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        if nivel_acesso == 'gerente':
            if usuario.empregado and usuario.empregado.sgSuperintendencia:
                area = usuario.empregado.sgSuperintendencia
                pode_trocar_area = False
            else:
                flash('Você não está vinculado a nenhuma área.', 'warning')
                return redirect(url_for('teletrabalho.index'))

        elif nivel_acesso in ['admin', 'moderador']:
            if area_filtro:
                area = area_filtro
            else:
                primeira_area = db.session.query(Empregado.sgSuperintendencia).filter(
                    Empregado.sgSuperintendencia.isnot(None),
                    Empregado.fkStatus == 1
                ).distinct().first()
                area = primeira_area[0] if primeira_area else None
            pode_trocar_area = True

        else:
            if usuario.empregado and usuario.empregado.sgSuperintendencia:
                area = usuario.empregado.sgSuperintendencia
                pode_trocar_area = False
            else:
                flash('Você não está vinculado a nenhuma área.', 'warning')
                return redirect(url_for('teletrabalho.index'))

        if not area:
            flash('Nenhuma área disponível.', 'warning')
            return redirect(url_for('teletrabalho.index'))

        # BUSCAR DADOS DO MÊS
        ano = int(mes_ref[:4])
        mes = int(mes_ref[4:])

        # ====================================================================
        # ✅ CORREÇÃO: CARREGAR DIAS ÚTEIS DA TABELA PAR_TB020_CALENDARIO
        # Uma única query para o mês inteiro
        # ====================================================================
        info_dias = montar_info_dias_mes(ano, mes)

        # Só TELETRABALHO (férias não aparecem como teletrabalho)
        teletrabalhos = Teletrabalho.query.join(
            Usuario, Teletrabalho.USUARIO_ID == Usuario.ID
        ).filter(
            Teletrabalho.MES_REFERENCIA == mes_ref,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        # Agrupar por dia uma única vez (sem consulta por registro)
        pessoas_por_dia = {}
        for t in teletrabalhos:
            pessoas_por_dia.setdefault(t.DATA_TELETRABALHO, []).append({
                'nome': t.usuario.NOME if t.usuario else 'Desconhecido',
                'tipo_periodo': t.TIPO_PERIODO,
                'observacao': t.OBSERVACAO
            })

        dias_semana_pt = ['Segunda', 'Terça', 'Quarta', 'Quinta', 'Sexta', 'Sábado', 'Domingo']
        dias_organizados = {}
        for data_atual in sorted(info_dias.keys()):
            info = info_dias[data_atual]
            pessoas_dia = sorted(pessoas_por_dia.get(data_atual, []), key=lambda x: x['nome'])
            dias_organizados[data_atual.strftime('%Y-%m-%d')] = {
                'data': data_atual,
                'dia_semana': dias_semana_pt[data_atual.weekday()],
                'eh_util': info['eh_util'],
                # Nesta tela o texto só aparece quando o dia não é útil
                'feriado': info['feriado'] if not info['eh_util'] else None,
                'qtd_pessoas': len(pessoas_dia),
                'pessoas': pessoas_dia
            }

        # CALCULAR ESTATÍSTICAS
        total_dias_com_pessoas = sum(1 for d in dias_organizados.values() if d['qtd_pessoas'] > 0)
        pessoas_unicas = set()
        for t in teletrabalhos:
            pessoas_unicas.add(t.USUARIO_ID)

        # BUSCAR TODAS AS ÁREAS (para filtro de admin/moderador)
        if pode_trocar_area:
            areas_disponiveis = db.session.query(
                Empregado.sgSuperintendencia,
                func.count(Empregado.pkPessoa).label('qtd')
            ).filter(
                Empregado.sgSuperintendencia.isnot(None),
                Empregado.fkStatus == 1
            ).group_by(Empregado.sgSuperintendencia).all()
        else:
            areas_disponiveis = []

        # PERÍODOS DISPONÍVEIS
        periodos = gerar_opcoes_periodo()

        nome_mes = nome_mes_extenso(ano, mes)

        return render_template('teletrabalho/visualizacao_geral.html',
                               dias_organizados=dias_organizados,
                               nome_mes=nome_mes,
                               area=area,
                               mes_referencia=mes_ref,
                               total_dias_com_pessoas=total_dias_com_pessoas,
                               total_pessoas_unicas=len(pessoas_unicas),
                               total_agendamentos=len(teletrabalhos),
                               pode_trocar_area=pode_trocar_area,
                               areas_disponiveis=areas_disponiveis,
                               periodos=periodos)

    except Exception as e:
        flash(f'Erro ao carregar visualização: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/calendario-visual')
@login_required
def calendario_visual():
    """Calendário visual com drag-and-drop para gestores"""
    try:
        usuario = Usuario.query.get(current_user.id)
        empregado = usuario.empregado

        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        mes_ref = request.args.get('mes_ref')
        area_filtro = request.args.get('area')
        tipo_area_filtro = request.args.get('tipo_area', 'superintendencia')

        if not mes_referencia_valido(mes_ref):
            mes_ref = date.today().strftime('%Y%m')

        if nivel_acesso == 'gerente':
            if not empregado:
                flash('Gerente sem vínculo de empregado.', 'warning')
                return redirect(url_for('teletrabalho.index'))
            area_filtro = empregado.sgSuperintendencia
            tipo_area_filtro = 'superintendencia'
            pode_escolher_area = False

        elif nivel_acesso in ['admin', 'moderador']:
            pode_escolher_area = True
            if not area_filtro:
                if empregado:
                    area_filtro = empregado.sgSuperintendencia
                    tipo_area_filtro = 'superintendencia'
                else:
                    primeira_area = db.session.query(
                        Empregado.sgSuperintendencia
                    ).filter(
                        Empregado.sgSuperintendencia.isnot(None),
                        Empregado.fkStatus == 1
                    ).first()
                    if primeira_area:
                        area_filtro = primeira_area[0]
                        tipo_area_filtro = 'superintendencia'
        else:
            flash('Você não tem permissão para acessar esta página.', 'danger')
            return redirect(url_for('teletrabalho.index'))

        if not area_filtro:
            flash('Área não identificada.', 'warning')
            return redirect(url_for('teletrabalho.index'))

        ano = int(mes_ref[:4])
        mes = int(mes_ref[4:])

        nome_mes = nome_mes_extenso(ano, mes)

        primeiro_dia = date(ano, mes, 1)
        primeiro_dia_grid = (primeiro_dia.weekday() + 1) % 7

        info_dias = montar_info_dias_mes(ano, mes)

        # Só TELETRABALHO: férias não podem ser arrastadas/movidas como teletrabalho
        teletrabalhos = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_ref,
            Teletrabalho.AREA == area_filtro,
            Teletrabalho.TIPO_AREA == tipo_area_filtro,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        pessoas_por_dia = {}
        for t in teletrabalhos:
            usuario_nome = t.usuario.NOME if t.usuario else "Desconhecido"
            partes = usuario_nome.split()
            if len(partes) > 1:
                nome_exibicao = f"{partes[0]} {partes[-1]}"
            else:
                nome_exibicao = partes[0] if partes else usuario_nome
            pessoas_por_dia.setdefault(t.DATA_TELETRABALHO, []).append({
                'id': t.ID,
                'usuario': usuario_nome,
                'nome_exibicao': nome_exibicao
            })

        dias_organizados = {}
        for data_atual in sorted(info_dias.keys()):
            info = info_dias[data_atual]
            dias_organizados[data_atual.strftime('%Y-%m-%d')] = {
                'numero': data_atual.day,
                'eh_util': info['eh_util'],
                'feriado': info['feriado'] if not info['eh_util'] else None,
                'pessoas': pessoas_por_dia.get(data_atual, [])
            }

        # Calcular resumo
        resumo_pessoas = calcular_resumo_pessoas(mes_ref, area_filtro, tipo_area_filtro)

        # Limite
        limite, total_pessoas = calcular_limite_area(area_filtro, tipo_area_filtro)

        # Filtros
        areas = obter_areas_disponiveis()
        periodos = gerar_opcoes_periodo()

        eh_gestor = eh_gestor_ou_admin(usuario)

        return render_template('teletrabalho/calendario_visual.html',
                               dias_organizados=dias_organizados,
                               nome_mes=nome_mes,
                               mes_ref=mes_ref,
                               area=area_filtro,
                               tipo_area=tipo_area_filtro,
                               limite=limite,
                               total_pessoas=total_pessoas,
                               areas=areas,
                               periodos=periodos,
                               primeiro_dia_grid=primeiro_dia_grid,
                               eh_gestor=eh_gestor,
                               resumo_pessoas=resumo_pessoas,
                               pode_escolher_area=pode_escolher_area)

    except Exception as e:
        flash(f'Erro ao carregar calendário visual: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))

@teletrabalho_bp.route('/exportar-excel/<mes_ref>')
@login_required
def exportar_excel(mes_ref):
    """Exporta calendário para Excel com nomes abreviados"""
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
        import io

        if not mes_referencia_valido(mes_ref):
            flash('Mês de referência inválido.', 'warning')
            return redirect(url_for('teletrabalho.calendario_visual'))

        usuario = Usuario.query.get(current_user.id)
        tipo_area = 'superintendencia'

        # Permissão: admin/moderador escolhem a área; gerente e usuário só a própria
        area = resolver_area_consulta(usuario, request.args.get('area'))
        if not area:
            flash('Área não identificada.', 'warning')
            return redirect(url_for('teletrabalho.index'))

        ano = int(mes_ref[:4])
        mes = int(mes_ref[4:])
        nome_mes = nome_mes_extenso(ano, mes, ' ')

        primeiro_dia = date(ano, mes, 1)
        info_dias = montar_info_dias_mes(ano, mes)

        # Só TELETRABALHO (férias não entram na planilha)
        teletrabalhos = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_ref,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_AREA == tipo_area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        # Pessoas por dia com nome abreviado ("João S.")
        dias_dados = {d: [] for d in info_dias.keys()}
        for tele in teletrabalhos:
            if tele.DATA_TELETRABALHO in dias_dados:
                nome_completo = tele.usuario.NOME if tele.usuario else 'Desconhecido'
                partes = nome_completo.split()
                if len(partes) >= 2:
                    nome_abreviado = f"{partes[0]} {partes[1][0]}."
                else:
                    nome_abreviado = partes[0] if partes else nome_completo
                dias_dados[tele.DATA_TELETRABALHO].append(nome_abreviado)

        wb = Workbook()
        ws = wb.active
        ws.title = f"Teletrabalho {nome_mes}"[:31]

        header_fill = PatternFill(start_color="667eea", end_color="667eea", fill_type="solid")
        header_font = Font(bold=True, color="FFFFFF", size=12)
        center_align = Alignment(horizontal="center", vertical="center", wrap_text=True)
        border = Border(left=Side(style='thin'), right=Side(style='thin'),
                        top=Side(style='thin'), bottom=Side(style='thin'))

        ws.merge_cells('A1:G1')
        ws['A1'] = f"Calendário de Teletrabalho - {nome_mes}"
        ws['A1'].font = Font(bold=True, size=14, color="FFFFFF")
        ws['A1'].fill = header_fill
        ws['A1'].alignment = center_align

        ws.merge_cells('A2:G2')
        ws['A2'] = f"Área: {area}"
        ws['A2'].font = Font(size=11, bold=True)
        ws['A2'].fill = PatternFill(start_color="e3f2fd", end_color="e3f2fd", fill_type="solid")
        ws['A2'].alignment = center_align

        dias_semana = ['DOMINGO', 'SEGUNDA', 'TERÇA', 'QUARTA', 'QUINTA', 'SEXTA', 'SÁBADO']
        row = 4
        for col, dia in enumerate(dias_semana, start=1):
            cell = ws.cell(row=row, column=col, value=dia)
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = center_align
            cell.border = border
            ws.column_dimensions[chr(64 + col)].width = 18

        row = 5
        col = (primeiro_dia.weekday() + 1) % 7 + 1

        for data_atual in sorted(info_dias.keys()):
            if col > 7:
                col = 1
                row += 1

            pessoas = dias_dados.get(data_atual, [])
            info = info_dias[data_atual]

            conteudo = f"{data_atual.day}"
            if not info['eh_util'] and info['feriado']:
                conteudo += f"\n{info['feriado']}"
            if pessoas:
                conteudo += "\n\n" + "\n".join(sorted(pessoas))

            cell = ws.cell(row=row, column=col, value=conteudo)
            cell.alignment = Alignment(horizontal="center", vertical="top", wrap_text=True)
            cell.border = border

            # Dia útil pela mesma fonte das telas (PAR_TB020_CALENDARIO)
            if not info['eh_util']:
                cell.fill = PatternFill(start_color="e0e0e0", end_color="e0e0e0", fill_type="solid")
                cell.font = Font(size=10, color="666666")
            elif pessoas:
                cell.fill = PatternFill(start_color="d4edda", end_color="d4edda", fill_type="solid")
                cell.font = Font(size=10, bold=True, color="155724")
            else:
                cell.font = Font(size=10)

            col += 1

        for r in range(5, row + 1):
            ws.row_dimensions[r].height = 80

        row += 2
        ws.merge_cells(f'A{row}:G{row}')
        ws[f'A{row}'] = "Legenda: Verde = Com teletrabalho | Cinza = Fim de semana/Feriado/Não útil"
        ws[f'A{row}'].font = Font(size=9, italic=True)
        ws[f'A{row}'].alignment = Alignment(horizontal="center")

        output = io.BytesIO()
        wb.save(output)
        output.seek(0)

        return send_file(
            output,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            as_attachment=True,
            download_name=f'Teletrabalho_{area}_{nome_mes.replace(" ", "_")}.xlsx'
        )

    except Exception as e:
        flash(f'Erro ao exportar: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.calendario_visual'))


@teletrabalho_bp.route('/mover-pessoa', methods=['POST'])
@login_required
def mover_pessoa():
    """Move pessoa de um dia para outro via drag-and-drop"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        return jsonify({'erro': 'Sem permissão'}), 403

    try:
        data = request.get_json(silent=True) or {}
        teletrabalho_id = int(data.get('teletrabalho_id'))
        data_nova_str = data.get('data_nova')

        teletrabalho = Teletrabalho.query.get(teletrabalho_id)
        if not teletrabalho or teletrabalho.DELETED_AT is not None:
            return jsonify({'erro': 'Registro não encontrado'}), 404

        # Só teletrabalho pode ser movido (férias têm tela própria)
        if (teletrabalho.TIPO_MARCACAO or 'TELETRABALHO') != 'TELETRABALHO':
            return jsonify({'erro': 'Somente dias de teletrabalho podem ser movidos.'}), 400

        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)
        permitido, msg = gerente_pode_acessar_area(usuario, teletrabalho.AREA)
        if not permitido:
            return jsonify({'erro': msg}), 403

        data_antiga = teletrabalho.DATA_TELETRABALHO
        data_nova = datetime.strptime(data_nova_str, '%Y-%m-%d').date()

        if data_antiga == data_nova:
            return jsonify({'erro': 'Mesma data'}), 400

        mes_referencia = teletrabalho.MES_REFERENCIA
        if data_nova.strftime('%Y%m') != mes_referencia:
            return jsonify({'erro': 'Não pode mover para outro mês'}), 400

        if not eh_dia_util(data_nova):
            return jsonify({'erro': f'Data não é dia útil ({motivo_dia_nao_util(data_nova)})'}), 400

        area = teletrabalho.AREA
        tipo_area = teletrabalho.TIPO_AREA

        bloqueado, bloqueio = BloqueioDia.dia_esta_bloqueado(data_nova, area, tipo_area)
        if bloqueado:
            motivo = bloqueio.MOTIVO if bloqueio and bloqueio.MOTIVO else 'bloqueado pelo gestor'
            return jsonify({'erro': f'Dia bloqueado: {motivo}'}), 400

        # A pessoa já está nesse dia?
        if Teletrabalho.datas_teletrabalho_usuario(teletrabalho.USUARIO_ID, [data_nova],
                                                   excluir_ids=[teletrabalho_id]):
            return jsonify({'erro': 'A pessoa já tem teletrabalho neste dia.'}), 400

        # Está de férias nesse dia?
        if Teletrabalho.datas_ferias_usuario(teletrabalho.USUARIO_ID, [data_nova]):
            return jsonify({'erro': 'A pessoa está de férias neste dia.'}), 400

        limite, _ = calcular_limite_area(area, tipo_area)
        qtd_no_dia = Teletrabalho.contar_pessoas_dia(data_nova, area, tipo_area)
        if qtd_no_dia >= limite:
            return jsonify({'erro': f'Dia lotado ({qtd_no_dia}/{limite})'}), 400

        if teletrabalho.TIPO_PERIODO == 'CINCO_DIAS_CORRIDOS':
            outros_dias = Teletrabalho.query.filter(
                Teletrabalho.USUARIO_ID == teletrabalho.USUARIO_ID,
                Teletrabalho.MES_REFERENCIA == mes_referencia,
                Teletrabalho.TIPO_PERIODO == 'CINCO_DIAS_CORRIDOS',
                Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
                Teletrabalho.STATUS == 'APROVADO',
                Teletrabalho.DELETED_AT.is_(None),
                Teletrabalho.ID != teletrabalho_id
            ).all()
            datas_mes = [d.DATA_TELETRABALHO for d in outros_dias] + [data_nova]
            valido, msg = Teletrabalho.validar_cinco_dias_corridos(
                teletrabalho.USUARIO_ID, datas_mes, mes_referencia, excluir_ids=[teletrabalho_id]
            )
            if not valido:
                return jsonify({'erro': msg}), 400

        elif teletrabalho.TIPO_PERIODO == 'TRES_CONSECUTIVOS':
            valido, msg = Teletrabalho.validar_tres_consecutivos(
                teletrabalho.USUARIO_ID, [data_nova], mes_referencia, excluir_ids=[teletrabalho_id]
            )
            if not valido:
                return jsonify({'erro': msg}), 400

        data_antiga_str = data_antiga.strftime('%d/%m/%Y')
        data_nova_str_br = data_nova.strftime('%d/%m/%Y')

        teletrabalho.DATA_TELETRABALHO = data_nova
        teletrabalho.UPDATED_AT = datetime.utcnow()
        db.session.commit()

        try:
            registrar_log(
                acao='editar',
                entidade='teletrabalho',
                entidade_id=teletrabalho_id,
                descricao=f'{nivel_acesso.upper()} moveu {teletrabalho.usuario.NOME} de {data_antiga_str} para {data_nova_str_br}'
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        return jsonify({'sucesso': True, 'mensagem': f'Movido para {data_nova_str_br}'})

    except Exception as e:
        db.session.rollback()
        return jsonify({'erro': f'Erro: {str(e)}'}), 500


def _eh_requisicao_ajax_ferias():
    """Identifica as chamadas AJAX das telas de férias (usuário e gestor)."""
    caminho = request.path or ''
    return '/teletrabalho/ferias/' in caminho or '/teletrabalho/admin/marcar-ferias/' in caminho


@teletrabalho_bp.errorhandler(Exception)
def _tratar_erro_teletrabalho(erro):
    """
    Garante que as chamadas AJAX de férias SEMPRE recebam JSON, mesmo quando
    o Flask gera uma página HTML de erro (404, 405, 500...). Para as demais
    páginas do teletrabalho o comportamento padrão do Flask é mantido.
    """
    from werkzeug.exceptions import HTTPException

    if _eh_requisicao_ajax_ferias():
        db.session.rollback()
        status = erro.code if isinstance(erro, HTTPException) and erro.code else 500
        print(f"[ERRO] teletrabalho férias ({request.path}): {str(erro)}")
        return jsonify({'sucesso': False, 'erro': f'Erro ao processar a solicitação: {str(erro)}'}), status

    if isinstance(erro, HTTPException):
        return erro
    # Demais páginas: devolve o erro ao Flask (comportamento padrão de antes)
    raise erro


@teletrabalho_bp.route('/ferias')
@login_required
def marcar_ferias():
    """Página para marcar férias"""
    try:
        usuario = Usuario.query.get(current_user.id)
        empregado = usuario.empregado

        if not empregado:
            flash('Você precisa estar vinculado a um empregado.', 'warning')
            return redirect(url_for('teletrabalho.index'))

        periodos = gerar_opcoes_periodo()

        # Buscar férias já marcadas
        ferias_marcadas = Teletrabalho.query.filter(
            Teletrabalho.USUARIO_ID == current_user.id,
            Teletrabalho.TIPO_MARCACAO == 'FERIAS',
            Teletrabalho.DELETED_AT.is_(None)
        ).order_by(Teletrabalho.DATA_TELETRABALHO).all()

        # ✅ ADICIONADO: Verificar se é gestor para passar ao template
        eh_gestor = eh_gestor_ou_admin(usuario)

        return render_template('teletrabalho/marcar_ferias.html',
                               periodos=periodos,
                               ferias_marcadas=ferias_marcadas,
                               eh_gestor=eh_gestor)  # ✅ NOVO PARÂMETRO
    except Exception as e:
        flash(f'Erro: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


def _montar_calendario_ferias(usuario_id, mes_referencia):
    """
    Monta os dias do mês para as telas de férias (usuário e gestor).
    Mesmas chaves nas duas telas: ja_marcado_ferias / ja_marcado_teletrabalho.
    """
    ano = int(mes_referencia[:4])
    mes = int(mes_referencia[4:])
    primeiro_dia = date(ano, mes, 1)

    info_dias = montar_info_dias_mes(ano, mes)

    registros = Teletrabalho.query.filter(
        Teletrabalho.USUARIO_ID == usuario_id,
        Teletrabalho.MES_REFERENCIA == mes_referencia,
        Teletrabalho.TIPO_MARCACAO.in_(['FERIAS', 'TELETRABALHO']),
        Teletrabalho.DELETED_AT.is_(None)
    ).all()

    datas_ferias = set()
    datas_teletrabalho = set()
    for r in registros:
        if r.TIPO_MARCACAO == 'FERIAS':
            datas_ferias.add(r.DATA_TELETRABALHO)
        elif r.STATUS == 'APROVADO':
            datas_teletrabalho.add(r.DATA_TELETRABALHO)

    dias = []
    for data_atual in sorted(info_dias.keys()):
        info = info_dias[data_atual]
        dias.append({
            'data': data_atual.strftime('%Y-%m-%d'),
            'dia': data_atual.day,
            'eh_util': info['eh_util'],
            'feriado': info['feriado'] if not info['eh_util'] else None,
            'ja_marcado_ferias': data_atual in datas_ferias,
            'ja_marcado_teletrabalho': data_atual in datas_teletrabalho
        })

    return {
        'sucesso': True,
        'dias': dias,
        'primeiro_dia_grid': (primeiro_dia.weekday() + 1) % 7
    }


def _validar_datas_ferias(usuario_id, datas, permitir_meses_passados):
    """Validação comum das férias. Retorna (True, None) ou (False, mensagem)."""
    if not datas:
        return False, 'Selecione pelo menos um dia'

    mes_atual = date.today().strftime('%Y%m')
    for d in datas:
        if not permitir_meses_passados and d.strftime('%Y%m') < mes_atual:
            return False, f'Não é possível marcar férias em meses anteriores ({d.strftime("%d/%m/%Y")}).'
        if not eh_dia_util(d):
            return False, f'{d.strftime("%d/%m/%Y")} não é dia útil ({motivo_dia_nao_util(d)}).'

    conflitos = Teletrabalho.datas_teletrabalho_usuario(usuario_id, datas)
    if conflitos:
        return False, ('Já existe teletrabalho marcado em: '
                       + ', '.join(d.strftime('%d/%m/%Y') for d in conflitos)
                       + '. Cancele esses dias de teletrabalho antes de marcar as férias.')
    return True, None


def _gravar_ferias(usuario_id, datas, area, observacao):
    """Grava os dias de férias que ainda não existem. Retorna a quantidade criada."""
    ja_existentes = set(Teletrabalho.datas_ferias_usuario(usuario_id, datas))
    criados = 0
    for data_ferias in sorted(set(datas)):
        if data_ferias in ja_existentes:
            continue
        db.session.add(Teletrabalho(
            USUARIO_ID=usuario_id,
            DATA_TELETRABALHO=data_ferias,
            MES_REFERENCIA=data_ferias.strftime('%Y%m'),
            AREA=area,
            TIPO_AREA='superintendencia',
            STATUS='APROVADO',
            TIPO_PERIODO='FERIAS',
            TIPO_MARCACAO='FERIAS',
            OBSERVACAO=observacao,
            APROVADO_POR=current_user.id,
            APROVADO_EM=datetime.now()
        ))
        criados += 1
    return criados


@teletrabalho_bp.route('/ferias/calendario/<mes_referencia>', methods=['GET'])
@login_required
def ferias_calendario(mes_referencia):
    """Retorna dados do calendário para marcação de férias via AJAX"""
    try:
        usuario = Usuario.query.get(current_user.id)
        if not usuario.empregado:
            return jsonify({'sucesso': False, 'erro': 'Sem vínculo com empregado'}), 403

        if not mes_referencia_valido(mes_referencia):
            return jsonify({'sucesso': False, 'erro': 'Mês de referência inválido'}), 400

        return jsonify(_montar_calendario_ferias(current_user.id, mes_referencia))

    except Exception as e:
        print(f"[ERRO] ferias_calendario: {str(e)}")
        import traceback
        traceback.print_exc()
        return jsonify({'sucesso': False, 'erro': str(e)}), 500


@teletrabalho_bp.route('/ferias/salvar', methods=['POST'])
@login_required
def salvar_ferias():
    """Salva marcação de férias do próprio usuário"""
    try:
        usuario = Usuario.query.get(current_user.id)
        empregado = usuario.empregado

        if not empregado:
            return jsonify({'sucesso': False, 'erro': 'Sem vínculo com empregado'}), 403

        dados = request.get_json(silent=True) or {}
        datas = [datetime.strptime(d, '%Y-%m-%d').date() for d in dados.get('datas', [])]

        valido, msg = _validar_datas_ferias(current_user.id, datas, permitir_meses_passados=False)
        if not valido:
            return jsonify({'sucesso': False, 'erro': msg}), 400

        criados = _gravar_ferias(current_user.id, datas, empregado.sgSuperintendencia,
                                 'Férias marcadas pelo usuário')
        db.session.commit()

        try:
            registrar_log(
                acao='criar',
                entidade='ferias',
                entidade_id=0,
                descricao=f'Usuário marcou {criados} dia(s) de férias: '
                          + ', '.join(d.strftime('%d/%m/%Y') for d in sorted(datas))
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        return jsonify({
            'sucesso': True,
            'mensagem': f'{criados} dia(s) de férias marcado(s)!'
        })

    except Exception as e:
        db.session.rollback()
        return jsonify({'sucesso': False, 'erro': str(e)}), 500


@teletrabalho_bp.route('/ferias/excluir/<int:id>', methods=['POST'])
@login_required
def excluir_ferias(id):
    """Exclui marcação de férias do próprio usuário"""
    try:
        ferias = Teletrabalho.query.get(id)

        if not ferias or ferias.DELETED_AT is not None:
            return jsonify({'sucesso': False, 'erro': 'Registro não encontrado'}), 404

        if ferias.USUARIO_ID != current_user.id:
            return jsonify({'sucesso': False, 'erro': 'Sem permissão'}), 403

        if ferias.TIPO_MARCACAO != 'FERIAS':
            return jsonify({'sucesso': False, 'erro': 'Não é registro de férias'}), 400

        data_removida = ferias.DATA_TELETRABALHO
        ferias.DELETED_AT = datetime.utcnow()
        db.session.commit()

        try:
            registrar_log(
                acao='excluir',
                entidade='ferias',
                entidade_id=id,
                descricao=f'Usuário removeu férias de {data_removida.strftime("%d/%m/%Y")}'
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        return jsonify({'sucesso': True, 'mensagem': 'Férias removidas!'})

    except Exception as e:
        db.session.rollback()
        return jsonify({'sucesso': False, 'erro': str(e)}), 500


@teletrabalho_bp.route('/admin/marcar-ferias', methods=['GET'])
@login_required
def admin_marcar_ferias():
    """Página para gestor marcar férias de usuários"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        # Buscar usuários da área (similar ao admin_cadastrar)
        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        if nivel_acesso in ['admin', 'moderador']:
            # Admin/Moderador vê todos
            usuarios_query = db.session.query(
                Usuario.ID,
                Usuario.NOME,
                Empregado.sgSuperintendencia,
                Empregado.dsCargo
            ).join(
                Empregado, Usuario.FK_PESSOA == Empregado.pkPessoa
            ).filter(
                Usuario.ATIVO == True,
                Usuario.DELETED_AT.is_(None),
                Empregado.fkStatus == 1,
                Empregado.sgSuperintendencia.isnot(None)
            ).order_by(Usuario.NOME).all()

        else:  # Gerente
            if not usuario.empregado:
                flash('Você não está vinculado a nenhuma área.', 'warning')
                return redirect(url_for('teletrabalho.index'))

            area_gerente = usuario.empregado.sgSuperintendencia

            usuarios_query = db.session.query(
                Usuario.ID,
                Usuario.NOME,
                Empregado.sgSuperintendencia,
                Empregado.dsCargo
            ).join(
                Empregado, Usuario.FK_PESSOA == Empregado.pkPessoa
            ).filter(
                Usuario.ATIVO == True,
                Usuario.DELETED_AT.is_(None),
                Empregado.fkStatus == 1,
                Empregado.sgSuperintendencia == area_gerente
            ).order_by(Usuario.NOME).all()

        usuarios = [
            {
                'id': u.ID,
                'nome': u.NOME,
                'area': u.sgSuperintendencia,
                'cargo': u.dsCargo
            }
            for u in usuarios_query
        ]

        periodos = gerar_opcoes_periodo()

        return render_template('teletrabalho/admin_marcar_ferias.html',
                               usuarios=usuarios,
                               periodos=periodos)

    except Exception as e:
        flash(f'Erro: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/admin/marcar-ferias/calendario/<int:usuario_id>/<mes_referencia>', methods=['GET'])
@login_required
def admin_ferias_calendario(usuario_id, mes_referencia):
    """Retorna dados do calendário para gestor marcar férias de usuário"""
    usuario_logado = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario_logado):
        return jsonify({'sucesso': False, 'erro': 'Sem permissão'}), 403

    try:
        if not mes_referencia_valido(mes_referencia):
            return jsonify({'sucesso': False, 'erro': 'Mês de referência inválido'}), 400

        usuario_alvo = Usuario.query.get(usuario_id)
        if not usuario_alvo or not usuario_alvo.empregado:
            return jsonify({'sucesso': False, 'erro': 'Usuário não encontrado ou sem vínculo com empregado'}), 404

        permitido, msg = gerente_pode_acessar_area(usuario_logado, usuario_alvo.empregado.sgSuperintendencia)
        if not permitido:
            return jsonify({'sucesso': False, 'erro': msg}), 403

        return jsonify(_montar_calendario_ferias(usuario_id, mes_referencia))

    except Exception as e:
        print(f"[ERRO] admin_ferias_calendario: {str(e)}")
        import traceback
        traceback.print_exc()
        return jsonify({'sucesso': False, 'erro': str(e)}), 500


@teletrabalho_bp.route('/admin/marcar-ferias/salvar', methods=['POST'])
@login_required
def admin_salvar_ferias():
    """Gestor salva férias de usuário"""
    usuario_logado = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario_logado):
        return jsonify({'sucesso': False, 'erro': 'Sem permissão'}), 403

    try:
        dados = request.get_json(silent=True) or {}
        usuario_id = int(dados.get('usuario_id'))
        datas = [datetime.strptime(d, '%Y-%m-%d').date() for d in dados.get('datas', [])]

        usuario_alvo = Usuario.query.get(usuario_id)
        if not usuario_alvo or not usuario_alvo.empregado:
            return jsonify({'sucesso': False, 'erro': 'Usuário não encontrado ou sem vínculo com empregado'}), 404

        area = usuario_alvo.empregado.sgSuperintendencia

        permitido, msg = gerente_pode_acessar_area(usuario_logado, area)
        if not permitido:
            return jsonify({'sucesso': False, 'erro': msg}), 403

        # Gestor pode lançar férias retroativas
        valido, msg = _validar_datas_ferias(usuario_id, datas, permitir_meses_passados=True)
        if not valido:
            return jsonify({'sucesso': False, 'erro': msg}), 400

        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario_logado)
        criados = _gravar_ferias(usuario_id, datas, area,
                                 f'[{nivel_acesso.upper()}] Férias marcadas por {usuario_logado.NOME}')
        db.session.commit()

        try:
            registrar_log(
                acao='criar',
                entidade='ferias',
                entidade_id=0,
                descricao=f'{nivel_acesso.upper()} marcou {criados} dia(s) de férias para {usuario_alvo.NOME}'
            )
        except Exception as log_error:
            print(f"[AVISO] Erro ao registrar log (não afeta a operação): {log_error}")

        return jsonify({
            'sucesso': True,
            'mensagem': f'{criados} dia(s) de férias marcado(s) para {usuario_alvo.NOME}!'
        })

    except Exception as e:
        db.session.rollback()
        return jsonify({'sucesso': False, 'erro': str(e)}), 500


# ==================== BLOQUEIO DE DIAS ====================

@teletrabalho_bp.route('/bloqueios')
@login_required
def listar_bloqueios():
    """Lista todos os bloqueios de dias"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado. Apenas gestores e admins.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    try:
        mes_ref = request.args.get('mes_ref')
        area_filtro = request.args.get('area')

        # Gerente vê SEMPRE só a própria área (ignora ?area= da URL)
        if not pode_ver_todas_areas(usuario):
            area_filtro = area_do_usuario(usuario)
            if not area_filtro:
                flash('Você não está vinculado a nenhuma área.', 'warning')
                return redirect(url_for('teletrabalho.index'))

        query = BloqueioDia.query.filter(
            BloqueioDia.DELETED_AT.is_(None)
        )
        if area_filtro:
            query = query.filter(BloqueioDia.AREA == area_filtro)

        # Filtrar por mês se especificado
        if mes_ref:
            query = query.filter(BloqueioDia.MES_REFERENCIA == mes_ref)

        bloqueios = query.order_by(BloqueioDia.DATA_BLOQUEIO.desc()).all()

        # Buscar áreas disponíveis
        if pode_ver_todas_areas(usuario):
            areas = db.session.query(
                Empregado.sgSuperintendencia
            ).filter(
                Empregado.sgSuperintendencia.isnot(None),
                Empregado.fkStatus == 1
            ).group_by(Empregado.sgSuperintendencia).all()
            areas_disponiveis = [a[0] for a in areas]
        else:
            areas_disponiveis = [area_filtro] if area_filtro else []

        periodos = gerar_opcoes_periodo()

        return render_template('teletrabalho/bloqueios.html',
                               bloqueios=bloqueios,
                               areas_disponiveis=areas_disponiveis,
                               periodos=periodos,
                               mes_ref=mes_ref,
                               area_filtro=area_filtro)

    except Exception as e:
        flash(f'Erro ao carregar bloqueios: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/bloqueios/adicionar', methods=['GET', 'POST'])
@login_required
def adicionar_bloqueio():
    """Adiciona bloqueio de dia"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado. Apenas gestores e admins.', 'danger')
        return redirect(url_for('teletrabalho.index'))

    if request.method == 'POST':
        try:
            datas_str = request.form.getlist('datas[]')
            motivo = request.form.get('motivo', '').strip()
            area = request.form.get('area')
            tipo_area = request.form.get('tipo_area', 'superintendencia')
            mes_referencia = request.form.get('mes_referencia')

            if not datas_str:
                flash('Selecione pelo menos um dia para bloquear.', 'warning')
                return redirect(url_for('teletrabalho.adicionar_bloqueio'))

            # Determinar área
            nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

            if nivel_acesso == 'gerente':
                if not usuario.empregado:
                    flash('Você não está vinculado a nenhuma área.', 'warning')
                    return redirect(url_for('teletrabalho.adicionar_bloqueio'))

                area = usuario.empregado.sgSuperintendencia
                tipo_area = 'superintendencia'
            elif not area:
                flash('Selecione uma área.', 'warning')
                return redirect(url_for('teletrabalho.adicionar_bloqueio'))

            # Converter strings para datas
            datas = [datetime.strptime(d, '%Y-%m-%d').date() for d in datas_str]

            bloqueios_adicionados = 0
            bloqueios_existentes = 0

            for data_bloqueio in datas:
                # ✅ NOVA LÓGICA: Verificar se já existe bloqueio na nova tabela
                ja_bloqueado, _ = BloqueioDia.dia_esta_bloqueado(data_bloqueio, area, tipo_area)

                if ja_bloqueado:
                    bloqueios_existentes += 1
                    continue

                # ✅ NOVA LÓGICA: Criar bloqueio na tabela específica
                bloqueio = BloqueioDia(
                    DATA_BLOQUEIO=data_bloqueio,
                    MES_REFERENCIA=data_bloqueio.strftime('%Y%m'),
                    AREA=area,
                    TIPO_AREA=tipo_area,
                    MOTIVO=motivo if motivo else 'Dia bloqueado pelo gestor',
                    BLOQUEADO_POR=current_user.id,
                    BLOQUEADO_EM=datetime.utcnow()
                )
                db.session.add(bloqueio)
                bloqueios_adicionados += 1

            db.session.commit()

            registrar_log(
                acao='criar',
                entidade='bloqueio_dia',
                entidade_id=0,
                descricao=f'{nivel_acesso.upper()} bloqueou {bloqueios_adicionados} dia(s) na área {area}'
            )

            mensagem = f'{bloqueios_adicionados} dia(s) bloqueado(s) com sucesso!'
            if bloqueios_existentes > 0:
                mensagem += f' ({bloqueios_existentes} dia(s) já estavam bloqueados)'

            flash(mensagem, 'success')

            # Avisar quem JÁ estava com teletrabalho nos dias bloqueados
            # (os registros são mantidos; o gestor decide se move ou cancela)
            ja_marcados = Teletrabalho.query.filter(
                Teletrabalho.DATA_TELETRABALHO.in_(datas),
                Teletrabalho.AREA == area,
                Teletrabalho.TIPO_AREA == tipo_area,
                Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
                Teletrabalho.STATUS == 'APROVADO',
                Teletrabalho.DELETED_AT.is_(None)
            ).order_by(Teletrabalho.DATA_TELETRABALHO).all()
            if ja_marcados:
                por_dia = {}
                for t in ja_marcados:
                    por_dia.setdefault(t.DATA_TELETRABALHO, []).append(
                        t.usuario.NOME if t.usuario else 'Desconhecido'
                    )
                detalhes = '; '.join(
                    f"{d.strftime('%d/%m')}: {', '.join(nomes)}" for d, nomes in sorted(por_dia.items())
                )
                flash(
                    'Atenção: já havia teletrabalho marcado nos dias bloqueados. '
                    f'Mova ou cancele no Calendário Visual. ({detalhes})',
                    'warning'
                )
            return redirect(url_for('teletrabalho.listar_bloqueios'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao bloquear dias: {str(e)}', 'danger')
            return redirect(url_for('teletrabalho.adicionar_bloqueio'))

    # GET - Exibir formulário (continua igual)
    try:
        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        if nivel_acesso == 'gerente':
            if not usuario.empregado:
                flash('Você não está vinculado a nenhuma área.', 'warning')
                return redirect(url_for('teletrabalho.index'))

            area = usuario.empregado.sgSuperintendencia
            areas_disponiveis = [area]
        else:
            # Admin ou Moderador
            areas = db.session.query(
                Empregado.sgSuperintendencia
            ).filter(
                Empregado.sgSuperintendencia.isnot(None),
                Empregado.fkStatus == 1
            ).group_by(Empregado.sgSuperintendencia).all()
            areas_disponiveis = [a[0] for a in areas]

        periodos = gerar_opcoes_periodo()

        return render_template('teletrabalho/adicionar_bloqueio.html',
                               areas_disponiveis=areas_disponiveis,
                               periodos=periodos)

    except Exception as e:
        flash(f'Erro ao carregar formulário: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.index'))


@teletrabalho_bp.route('/bloqueios/calendario/<mes_referencia>')
@teletrabalho_bp.route('/bloqueios/calendario/<mes_referencia>/<area>/<tipo_area>')
@login_required
def bloqueios_calendario(mes_referencia, area=None, tipo_area=None):
    """
    Retorna calendário para tela de bloqueios (JSON).
    Aceita a área na URL (/<mes>/<area>/<tipo>) ou na querystring (?area=&tipo_area=),
    que é o formato usado pela tela adicionar_bloqueio.html.
    """
    area = area or request.args.get('area')
    tipo_area = tipo_area or request.args.get('tipo_area', 'superintendencia')
    try:
        if not area:
            return jsonify({'erro': 'Informe a área'}), 400
        if not mes_referencia_valido(mes_referencia):
            return jsonify({'erro': 'Mês de referência inválido'}), 400

        usuario = Usuario.query.get(current_user.id)
        if not eh_gestor_ou_admin(usuario):
            return jsonify({'erro': 'Acesso negado'}), 403

        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        if nivel_acesso == 'gerente':
            if not usuario.empregado:
                return jsonify({'erro': 'Sem vínculo com empregado'}), 403
            if area != usuario.empregado.sgSuperintendencia:
                return jsonify({'erro': 'Você só pode bloquear dias da sua área'}), 403

        ano = int(mes_referencia[:4])
        mes = int(mes_referencia[4:])

        primeiro_dia = date(ano, mes, 1)
        ultimo_dia = date(ano, mes, calendar.monthrange(ano, mes)[1])

        info_dias = montar_info_dias_mes(ano, mes)

        # Buscar bloqueios
        bloqueios = BloqueioDia.listar_bloqueios_mes(mes_referencia, area, tipo_area)
        datas_bloqueadas = {b.DATA_BLOQUEIO.strftime('%Y-%m-%d'): b.MOTIVO for b in bloqueios}

        # Buscar teletrabalhos já agendados
        teletrabalhos = Teletrabalho.query.filter(
            Teletrabalho.MES_REFERENCIA == mes_referencia,
            Teletrabalho.AREA == area,
            Teletrabalho.TIPO_AREA == tipo_area,
            Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
            Teletrabalho.STATUS == 'APROVADO',
            Teletrabalho.DELETED_AT.is_(None)
        ).all()

        teletrabalhos_por_dia = {}
        for t in teletrabalhos:
            data_str = t.DATA_TELETRABALHO.strftime('%Y-%m-%d')
            if data_str not in teletrabalhos_por_dia:
                teletrabalhos_por_dia[data_str] = 0
            teletrabalhos_por_dia[data_str] += 1

        # Montar dias (dias úteis + feriados em 2 consultas)
        dias = []
        for data_atual in sorted(info_dias.keys()):
            data_str = data_atual.strftime('%Y-%m-%d')
            info = info_dias[data_atual]
            dias.append({
                'data': data_str,
                'dia': data_atual.day,
                'eh_util': info['eh_util'],
                'ja_bloqueado': data_str in datas_bloqueadas,
                'motivo_bloqueio': datas_bloqueadas.get(data_str, ''),
                'qtd_teletrabalhos': teletrabalhos_por_dia.get(data_str, 0),
                'feriado': info['feriado']
            })

        return jsonify({
            'sucesso': True,
            'dias': dias,
            'primeiro_dia_grid': (primeiro_dia.weekday() + 1) % 7
        })

    except Exception as e:
        return jsonify({'erro': str(e)}), 500


@teletrabalho_bp.route('/bloqueios/excluir/<int:id>', methods=['POST'])
@login_required
def excluir_bloqueio(id):
    """Remove bloqueio de dia (soft delete)"""
    usuario = Usuario.query.get(current_user.id)

    if not eh_gestor_ou_admin(usuario):
        flash('Acesso negado. Apenas gestores e admins.', 'danger')
        return redirect(url_for('teletrabalho.listar_bloqueios'))

    try:
        # ✅ NOVA LÓGICA: Buscar na nova tabela
        bloqueio = BloqueioDia.query.get_or_404(id)

        # Validar permissão para gerentes
        nivel_acesso = verificar_nivel_acesso_teletrabalho(usuario)

        if nivel_acesso == 'gerente':
            if not usuario.empregado:
                flash('Sem vínculo com empregado.', 'danger')
                return redirect(url_for('teletrabalho.listar_bloqueios'))

            if bloqueio.AREA != usuario.empregado.sgSuperintendencia:
                flash('Você só pode desbloquear dias da sua área.', 'danger')
                return redirect(url_for('teletrabalho.listar_bloqueios'))

        # Soft delete
        data_bloqueada = bloqueio.DATA_BLOQUEIO
        area_bloqueada = bloqueio.AREA

        bloqueio.DELETED_AT = datetime.utcnow()
        db.session.commit()

        registrar_log(
            acao='excluir',
            entidade='bloqueio_dia',
            entidade_id=id,
            descricao=f'{nivel_acesso.upper()} desbloqueou dia {data_bloqueada.strftime("%d/%m/%Y")} na área {area_bloqueada}'
        )

        flash('Bloqueio removido com sucesso!', 'success')
        return redirect(url_for('teletrabalho.listar_bloqueios'))

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao remover bloqueio: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.listar_bloqueios'))

@teletrabalho_bp.route('/exportar-pdf/<mes_referencia>')
@login_required
def exportar_pdf(mes_referencia):
    """Exporta a visualização geral para PDF"""
    try:
        return _gerar_pdf_visualizacao(mes_referencia)
    except Exception as e:
        flash(f'Erro ao exportar PDF: {str(e)}', 'danger')
        return redirect(url_for('teletrabalho.visualizacao_geral'))


def _gerar_pdf_visualizacao(mes_referencia):
    if not mes_referencia_valido(mes_referencia):
        flash('Mês de referência inválido.', 'warning')
        return redirect(url_for('teletrabalho.visualizacao_geral'))

    usuario = Usuario.query.get(current_user.id)

    # Permissão: admin/moderador escolhem a área; gerente e usuário só a própria
    area = resolver_area_consulta(usuario, request.args.get('area'))
    if not area:
        flash('Área não identificada.', 'warning')
        return redirect(url_for('teletrabalho.index'))

    ano = int(mes_referencia[:4])
    mes = int(mes_referencia[4:])
    nome_mes = nome_mes_extenso(ano, mes)

    info_dias = montar_info_dias_mes(ano, mes)

    # Só TELETRABALHO (férias não aparecem como teletrabalho)
    teletrabalhos = Teletrabalho.query.join(
        Usuario, Teletrabalho.USUARIO_ID == Usuario.ID
    ).filter(
        Teletrabalho.MES_REFERENCIA == mes_referencia,
        Teletrabalho.AREA == area,
        Teletrabalho.TIPO_MARCACAO == 'TELETRABALHO',
        Teletrabalho.STATUS == 'APROVADO',
        Teletrabalho.DELETED_AT.is_(None)
    ).all()

    dias_semana_pt = ['Segunda', 'Terça', 'Quarta', 'Quinta', 'Sexta', 'Sábado', 'Domingo']
    dias_organizados = {}
    for data_atual in sorted(info_dias.keys()):
        dias_organizados[data_atual.strftime('%Y-%m-%d')] = {
            'data': data_atual,
            'dia_semana': dias_semana_pt[data_atual.weekday()],
            'pessoas': []
        }

    for tele in teletrabalhos:
        data_str = tele.DATA_TELETRABALHO.strftime('%Y-%m-%d')
        if data_str in dias_organizados:
            nome_completo = tele.usuario.NOME if tele.usuario else 'Desconhecido'
            partes = nome_completo.split()
            nome_abreviado = f"{partes[0]} {partes[1][0]}." if len(partes) >= 2 else (partes[0] if partes else nome_completo)
            dias_organizados[data_str]['pessoas'].append({
                'nome': nome_abreviado,
                'tipo_periodo': tele.TIPO_PERIODO
            })

    # Gerar PDF
    buffer = BytesIO()
    doc = SimpleDocTemplate(buffer, pagesize=letter, rightMargin=inch, leftMargin=inch, topMargin=inch, bottomMargin=inch)

    styles = getSampleStyleSheet()
    title_style = ParagraphStyle('title', parent=styles['Heading1'], fontSize=18, spaceAfter=30, alignment=1)
    normal_style = styles['Normal']

    elements = []

    # Cabeçalho
    elements.append(Paragraph(f"<b>Calendário de Teletrabalho - {nome_mes}</b>", title_style))
    elements.append(Paragraph(f"<b>Área:</b> {area}", normal_style))
    elements.append(Spacer(1, 0.5 * inch))

    # Tabela com dias e pessoas
    data = [['Data', 'Dia da Semana', 'Pessoas em Teletrabalho']]
    for data_str, info in sorted(dias_organizados.items()):
        pessoas = ', '.join([p['nome'] for p in info['pessoas']]) if info['pessoas'] else 'Nenhuma'
        data.append([info['data'].strftime('%d/%m/%Y'), info['dia_semana'], pessoas])

    table = Table(data, colWidths=[1.5*inch, 1.5*inch, 4*inch])
    table.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.grey),
        ('TEXTCOLOR', (0, 0), (-1, 0), colors.whitesmoke),
        ('ALIGN', (0, 0), (-1, -1), 'CENTER'),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('FONTSIZE', (0, 0), (-1, 0), 12),
        ('BOTTOMPADDING', (0, 0), (-1, 0), 12),
        ('BACKGROUND', (0, 1), (-1, -1), colors.beige),
        ('GRID', (0, 0), (-1, -1), 1, colors.black),
    ]))
    elements.append(table)

    # Rodapé
    elements.append(Spacer(1, 0.5 * inch))
    elements.append(Paragraph("Gerado automaticamente pelo sistema de teletrabalho.", normal_style))

    doc.build(elements)
    buffer.seek(0)

    return send_file(buffer, as_attachment=True, download_name=f'visualizacao_geral_{area}_{mes_referencia}.pdf', mimetype='application/pdf')
