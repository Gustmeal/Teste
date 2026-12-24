from flask import Blueprint, render_template, redirect, url_for, request, flash, jsonify
from flask import render_template, request, redirect, url_for, flash, jsonify, send_file
from flask_login import login_required, current_user
from app import db
from app.models.relacao_imovel_contrato import RelacaoImovelContratoParcelamento
from app.utils.audit import registrar_log
from datetime import datetime
from sqlalchemy import text
from app.models.despesas_analitico import DespesasAnalitico, OcorrenciasMovItemServico
from decimal import Decimal
from app.models.evidencias_sumov import EvidenciasSumov
from datetime import datetime, date
from app.models.deliberacao_pagamento import DeliberacaoPagamento
from flask import send_file
from dateutil.relativedelta import relativedelta
from datetime import timedelta
from flask import request, render_template, redirect, url_for, flash, jsonify, send_file
from flask_login import login_required, current_user
from sqlalchemy import text, func, distinct
from app import db
from app.models.deliberacao_pagamento import DeliberacaoPagamento
from app.utils.audit import registrar_log
from datetime import datetime
from decimal import Decimal
from app.models.ans_apuracao import AnsApuracao, AnsItensFaturamento
from app.models.usuario import Empregado, Usuario
from app.models.config_movimentacao_imovel import ConfigMovimentacaoImovel
from app.utils import permissoes_sumov

sumov_bp = Blueprint('sumov', __name__, url_prefix='/sumov')
# Barra os aplicativos da SUMOV que foram retirados do usuário (tela Permissões)
sumov_bp.before_request(permissoes_sumov.bloquear_sem_acesso)

@sumov_bp.context_processor
def inject_current_year():
    from datetime import datetime
    return {
        'current_year': datetime.utcnow().year,
        'data_hoje': datetime.now().strftime('%d/%m/%Y')  # ADICIONE ESTA LINHA
    }

@sumov_bp.context_processor
def inject_datetime():
    """Injeta datetime e ano atual no contexto de todos os templates do SUMOV"""
    return {
        'datetime': datetime,
        'current_year': datetime.utcnow().year
    }
@sumov_bp.route('/')

@login_required
def index():
    """Dashboard principal do SUMOV"""
    # Estatísticas
    total_vinculacoes = RelacaoImovelContratoParcelamento.query.filter_by(
        DELETED_AT=None
    ).count()

    # Vinculações do mês atual
    inicio_mes = datetime.now().replace(day=1, hour=0, minute=0, second=0)
    vinculacoes_mes = RelacaoImovelContratoParcelamento.query.filter(
        RelacaoImovelContratoParcelamento.CREATED_AT >= inicio_mes,
        RelacaoImovelContratoParcelamento.DELETED_AT == None
    ).count()

    # Últimas vinculações
    ultimas_vinculacoes = RelacaoImovelContratoParcelamento.query.filter_by(
        DELETED_AT=None
    ).order_by(
        RelacaoImovelContratoParcelamento.CREATED_AT.desc()
    ).limit(5).all()

    from app.utils.laudos import alerta_menu
    acessos = permissoes_sumov.acessos_do_usuario()
    return render_template('sumov/index.html',
                           total_vinculacoes=total_vinculacoes,
                           vinculacoes_mes=vinculacoes_mes,
                           ultimas_vinculacoes=ultimas_vinculacoes,
                           alerta_laudos=alerta_menu() if 'sumov_laudos' in acessos else None,
                           acessos=acessos,
                           pode_gerenciar=permissoes_sumov.pode_gerenciar())


# =====================================================
# PERMISSÕES DOS APLICATIVOS DA SUMOV
# =====================================================

@sumov_bp.route('/permissoes')
@login_required
def permissoes():
    """Quem pode abrir cada aplicativo da SUMOV (admin, moderador e Superintendente da SUMOV)"""
    if not permissoes_sumov.pode_gerenciar():
        flash('Só administradores, moderadores e o Superintendente da SUMOV podem ver as permissões.', 'warning')
        return redirect(url_for('sumov.index'))
    return render_template('sumov/permissoes/index.html',
                           apps=permissoes_sumov.aplicativos(),
                           pessoas=permissoes_sumov.listar_pessoas())


@sumov_bp.route('/permissoes/salvar', methods=['POST'])
@login_required
def permissoes_salvar():
    """Libera ou retira aplicativos da SUMOV de uma ou mais pessoas"""
    if not permissoes_sumov.pode_gerenciar():
        return jsonify({'success': False, 'message': 'Você não pode alterar as permissões.'}), 403
    dados = request.get_json(silent=True)
    try:
        usuarios = [int(u) for u in dados['usuarios']]
        sistemas = [str(c) for c in dados['sistemas']]
        acesso = dados['acesso']
        if not isinstance(acesso, bool):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        return jsonify({'success': False, 'message': 'Pedido inválido.'}), 400

    try:
        mudancas = permissoes_sumov.salvar(usuarios, sistemas, acesso)
    except ValueError as e:
        return jsonify({'success': False, 'message': str(e)}), 400
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao salvar: {}'.format(str(e))}), 500

    apps = permissoes_sumov.aplicativos()
    for pessoa, chaves in mudancas:
        quais = apps[chaves[0]]['nome'] if len(chaves) == 1 else '{} aplicativos'.format(len(chaves))
        registrar_log(
            acao='editar',
            entidade='permissoes_sumov',
            entidade_id=pessoa['id'],
            descricao='SUMOV: acesso {} {}: {}'.format(
                'liberado para' if acesso else 'retirado de', pessoa['nome'], quais)[:255],     # tamanho da coluna
            dados_antigos=dict((c, not acesso) for c in chaves),
            dados_novos=dict((c, acesso) for c in chaves)
        )
    return jsonify({'success': True, 'alteradas': len(mudancas)})


@sumov_bp.route('/relacao-imovel-contrato')
@login_required
def relacao_imovel_contrato():
    """Dashboard do sistema de relação imóvel/contrato"""
    # Estatísticas específicas
    total_contratos = db.session.query(
        RelacaoImovelContratoParcelamento.NR_CONTRATO
    ).filter_by(DELETED_AT=None).distinct().count()

    total_imoveis = db.session.query(
        RelacaoImovelContratoParcelamento.NR_IMOVEL
    ).filter_by(DELETED_AT=None).distinct().count()

    total_vinculacoes = RelacaoImovelContratoParcelamento.query.filter_by(
        DELETED_AT=None
    ).count()

    return render_template('sumov/relacao_imovel_contrato/index.html',
                           total_contratos=total_contratos,
                           total_imoveis=total_imoveis,
                           total_vinculacoes=total_vinculacoes)


@sumov_bp.route('/relacao-imovel-contrato/lista')
@login_required
def lista_vinculacoes():
    """Lista todas as vinculações"""
    vinculacoes = RelacaoImovelContratoParcelamento.listar_vinculacoes_ativas()

    return render_template('sumov/relacao_imovel_contrato/lista.html',
                           vinculacoes=vinculacoes)


@sumov_bp.route('/relacao-imovel-contrato/nova', methods=['GET', 'POST'])
@login_required
def nova_vinculacao():
    """Criar nova vinculação entre contrato e imóvel"""
    if request.method == 'POST':
        try:
            nr_contrato = request.form.get('nr_contrato', '').strip()
            nr_imovel = request.form.get('nr_imovel', '').strip()

            # Validações
            if not nr_contrato or not nr_imovel:
                flash('Por favor, preencha todos os campos.', 'danger')
                return redirect(url_for('sumov.nova_vinculacao'))

            # Validar formato (12 dígitos)
            if len(nr_contrato) != 12 or not nr_contrato.isdigit():
                flash('Número do contrato deve ter 12 dígitos.', 'danger')
                return redirect(url_for('sumov.nova_vinculacao'))

            if len(nr_imovel) != 12 or not nr_imovel.isdigit():
                flash('Número do imóvel deve ter 12 dígitos.', 'danger')
                return redirect(url_for('sumov.nova_vinculacao'))

            # Verificar se já existe vinculação
            if RelacaoImovelContratoParcelamento.verificar_vinculacao_existente(nr_contrato, nr_imovel):
                flash('Esta vinculação já existe no sistema.', 'warning')
                return redirect(url_for('sumov.nova_vinculacao'))

            # Criar nova vinculação
            nova_relacao = RelacaoImovelContratoParcelamento(
                NR_CONTRATO=nr_contrato,
                NR_IMOVEL=nr_imovel
            )

            db.session.add(nova_relacao)
            db.session.commit()

            # Registrar log de auditoria com informação do usuário
            registrar_log(
                acao='criar',
                entidade='relacao_imovel_contrato',
                entidade_id=f"{nr_contrato}-{nr_imovel}",
                descricao=f'Nova vinculação criada: Contrato {nr_contrato} - Imóvel {nr_imovel}'
            )

            flash('Vinculação criada com sucesso!', 'success')
            return redirect(url_for('sumov.lista_vinculacoes'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao criar vinculação: {str(e)}', 'danger')
            return redirect(url_for('sumov.nova_vinculacao'))

    return render_template('sumov/relacao_imovel_contrato/nova.html')


@sumov_bp.route('/relacao-imovel-contrato/excluir/<contrato>/<imovel>', methods=['POST'])
@login_required
def excluir_vinculacao(contrato, imovel):
    """Excluir vinculação (soft delete)"""
    try:
        vinculacao = RelacaoImovelContratoParcelamento.query.filter_by(
            NR_CONTRATO=contrato,
            NR_IMOVEL=imovel,
            DELETED_AT=None
        ).first()

        if not vinculacao:
            flash('Vinculação não encontrada.', 'warning')
            return redirect(url_for('sumov.lista_vinculacoes'))

        # Soft delete - apenas marca a data de exclusão
        vinculacao.DELETED_AT = datetime.utcnow()

        db.session.commit()

        # Registrar log de auditoria com informação do usuário
        registrar_log(
            acao='excluir',
            entidade='relacao_imovel_contrato',
            entidade_id=f"{contrato}-{imovel}",
            descricao=f'Vinculação excluída: Contrato {contrato} - Imóvel {imovel}'
        )

        flash('Vinculação excluída com sucesso!', 'success')

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao excluir vinculação: {str(e)}', 'danger')

    return redirect(url_for('sumov.lista_vinculacoes'))


@sumov_bp.route('/relacao-imovel-contrato/buscar-vinculacoes', methods=['GET'])
@login_required
def buscar_vinculacoes():
    """Busca vinculações por contrato ou imóvel"""
    termo = request.args.get('termo', '').strip()
    tipo = request.args.get('tipo', 'contrato')  # 'contrato' ou 'imovel'

    if not termo:
        return jsonify({'vinculacoes': []})

    query = RelacaoImovelContratoParcelamento.query.filter_by(DELETED_AT=None)

    if tipo == 'contrato':
        query = query.filter(RelacaoImovelContratoParcelamento.NR_CONTRATO.like(f'%{termo}%'))
    else:
        query = query.filter(RelacaoImovelContratoParcelamento.NR_IMOVEL.like(f'%{termo}%'))

    vinculacoes = query.limit(10).all()

    resultado = []
    for v in vinculacoes:
        resultado.append({
            'nr_contrato': v.NR_CONTRATO,
            'nr_imovel': v.NR_IMOVEL,
            'data_criacao': v.CREATED_AT.strftime('%d/%m/%Y %H:%M') if v.CREATED_AT else ''
        })

    return jsonify({'vinculacoes': resultado})


@sumov_bp.route('/despesas-pagamentos')
@login_required
def despesas_pagamentos():
    """Dashboard do sistema de despesas e pagamentos"""
    total_registros = DespesasAnalitico.query.filter_by(
        NO_ORIGEM_REGISTRO='SUMOV'
    ).count()

    # Total do mês atual
    inicio_mes = datetime.now().replace(day=1, hour=0, minute=0, second=0)
    registros_mes = DespesasAnalitico.query.filter(
        DespesasAnalitico.DT_REFERENCIA >= inicio_mes,
        DespesasAnalitico.NO_ORIGEM_REGISTRO == 'SUMOV'
    ).count()

    # Valor total de despesas
    valor_total = db.session.query(
        db.func.sum(DespesasAnalitico.VR_DESPESA)
    ).filter_by(NO_ORIGEM_REGISTRO='SUMOV').scalar() or 0

    return render_template('sumov/despesas_pagamentos/index.html',
                           total_registros=total_registros,
                           registros_mes=registros_mes,
                           valor_total=valor_total)


@sumov_bp.route('/despesas-pagamentos/lista')
@login_required
def lista_despesas():
    """Lista todas as despesas registradas pelo SUMOV"""
    despesas = DespesasAnalitico.listar_despesas_sumov()
    return render_template('sumov/despesas_pagamentos/lista.html',
                           despesas=despesas)


@sumov_bp.route('/despesas-pagamentos/verificar-duplicata', methods=['POST'])
@login_required
def verificar_duplicata_despesa():
    """Verifica se já existe registro com os mesmos dados"""
    try:
        data = request.get_json()

        nr_contrato = data.get('nr_contrato', '').strip()
        id_item_servico = int(data.get('id_item_servico'))
        dt_lancamento = data.get('dt_lancamento')
        vr_despesa = data.get('vr_despesa', '0').replace(',', '.')

        origem = DespesasAnalitico.verificar_registro_existente(
            nr_contrato,
            id_item_servico,
            dt_lancamento,
            vr_despesa
        )

        return jsonify({
            'existe': origem is not None,
            'origem': origem
        })

    except Exception as e:
        return jsonify({
            'erro': str(e)
        }), 400


@sumov_bp.route('/despesas-pagamentos/nova', methods=['GET', 'POST'])
@login_required
def nova_despesa():
    """Criar novo registro de pagamento de despesa"""
    if request.method == 'POST':
        try:
            # Captura os dados do formulário
            nr_contrato = request.form.get('nr_contrato', '').strip()
            id_item_servico = int(request.form.get('id_item_servico'))
            dt_lancamento = datetime.strptime(request.form.get('dt_lancamento_pagamento'), '%Y-%m-%d')
            vr_despesa = Decimal(request.form.get('vr_despesa', '0').replace(',', '.'))
            dsc_tipo_forma_pgto = request.form.get('dsc_tipo_forma_pgto')
            confirmar_sisgea = request.form.get('confirmar_sisgea') == 'true'

            # Validações
            if not nr_contrato:
                flash('Por favor, informe o número do contrato.', 'danger')
                return redirect(url_for('sumov.nova_despesa'))

            # Verificar duplicata ANTES de prosseguir
            origem_existente = DespesasAnalitico.verificar_registro_existente(
                nr_contrato,
                id_item_servico,
                dt_lancamento,
                vr_despesa
            )

            # Se já existe registro SUMOV, bloqueia totalmente
            if origem_existente == 'SUMOV':
                flash(
                    'Este registro já foi inserido anteriormente pelo SUMOV com os mesmos dados (Contrato, Item de Serviço, Data de Pagamento e Valor).',
                    'danger')
                return redirect(url_for('sumov.nova_despesa'))

            # Se existe registro SISGEA e usuário não confirmou, retorna para confirmação
            if origem_existente == 'SISGEA' and not confirmar_sisgea:
                # Isso nunca deve acontecer porque o JavaScript trata isso
                # Mas deixamos como segurança
                flash('Este contrato já possui registro no SISGEA. Por favor, confirme se deseja continuar.', 'warning')
                return redirect(url_for('sumov.nova_despesa'))

            # Busca o item de serviço selecionado
            item_servico = OcorrenciasMovItemServico.query.get(id_item_servico)
            if not item_servico:
                flash('Item de serviço inválido.', 'danger')
                return redirect(url_for('sumov.nova_despesa'))

            # Gera o número de ocorrência
            nr_ocorrencia = DespesasAnalitico.obter_proximo_numero_ocorrencia(nr_contrato)

            # NOVA LÓGICA: Determina o ID_ITEM_SISCOR baseado no ID_ITEM_SERVICO
            if id_item_servico in [32, 33, 66]:
                id_item_siscor = 1491
            elif id_item_servico in [35, 36, 69]:
                id_item_siscor = 1490
            else:
                id_item_siscor = 1159

            # Cria o novo registro
            nova_despesa = DespesasAnalitico(
                DT_REFERENCIA=datetime.now().date(),
                NR_CONTRATO=nr_contrato,
                NR_OCORRENCIA=nr_ocorrencia,
                DSC_ITEM_SERVICO=item_servico.DSC_ITEM_SERVICO,
                DT_LANCAMENTO_PAGAMENTO=dt_lancamento.date(),
                VR_DESPESA=vr_despesa,
                estadoLancamento='Pagamento Efetuado',
                ID_ITEM_SISCOR=id_item_siscor,  # Agora usa a variável determinada pela lógica
                ID_ITEM_SERVICO=id_item_servico,
                NR_CTR_ORIGINAL_TABELA=nr_contrato,
                DSC_TIPO_FORMA_PGTO=dsc_tipo_forma_pgto,
                NO_ORIGEM_REGISTRO='SUMOV'
            )

            db.session.add(nova_despesa)
            db.session.commit()

            # Registrar log
            msg_log = f'Novo pagamento registrado: Contrato {nr_contrato} - Ocorrência {nr_ocorrencia} - Valor R$ {vr_despesa} - ID_ITEM_SISCOR: {id_item_siscor}'
            if origem_existente == 'SISGEA':
                msg_log += ' (Confirmado apesar de existir no SISGEA)'

            registrar_log(
                acao='criar',
                entidade='despesa_pagamento',
                entidade_id=nr_ocorrencia,
                descricao=msg_log
            )

            flash('Pagamento registrado com sucesso!', 'success')
            return redirect(url_for('sumov.lista_despesas'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao registrar pagamento: {str(e)}', 'danger')
            return redirect(url_for('sumov.nova_despesa'))

    # GET - Carrega os itens de serviço permitidos
    itens_servico = OcorrenciasMovItemServico.listar_itens_permitidos()

    return render_template('sumov/despesas_pagamentos/nova.html',
                           itens_servico=itens_servico)

@sumov_bp.route('/evidencias')
@login_required
def evidencias_index():
    """Dashboard do sistema de Evidências SUMOV"""
    # Estatísticas diretas do banco
    total_evidencias = EvidenciasSumov.query.count()

    # Evidências do mês atual - usando DATE
    from datetime import datetime
    hoje = datetime.now()
    primeiro_dia_mes = date(hoje.year, hoje.month, 1)

    evidencias_mes = EvidenciasSumov.query.filter(
        db.func.year(EvidenciasSumov.MESANO) == hoje.year,
        db.func.month(EvidenciasSumov.MESANO) == hoje.month
    ).count()

    # Valor total das evidências
    valor_total = db.session.query(
        db.func.sum(EvidenciasSumov.VALOR)
    ).scalar() or 0

    # Últimas 5 evidências cadastradas (por ID decrescente)
    ultimas_evidencias = EvidenciasSumov.query.order_by(
        EvidenciasSumov.ID.desc()
    ).limit(5).all()

    return render_template('sumov/evidencias/index.html',
                           total_evidencias=total_evidencias,
                           evidencias_mes=evidencias_mes,
                           valor_total=valor_total,
                           ultimas_evidencias=ultimas_evidencias)


@sumov_bp.route('/evidencias/lista')
@login_required
def evidencias_lista():
    """Lista todas as evidências cadastradas no banco"""
    # Buscar todas as evidências diretamente do banco
    evidencias = EvidenciasSumov.listar_todas()

    return render_template('sumov/evidencias/lista.html',
                           evidencias=evidencias)


@sumov_bp.route('/evidencias/nova', methods=['GET', 'POST'])
@login_required
def evidencias_nova():
    """Criar nova evidência no banco"""
    if request.method == 'POST':
        try:
            # Captura dados do formulário
            nr_contrato = request.form.get('nr_contrato', '').strip()
            mesano = request.form.get('mesano', '').strip()
            valor_str = request.form.get('valor', '0').strip()
            descricao = request.form.get('descricao', '').strip()
            id_item = request.form.get('id_item', '').strip()

            # Validações dos campos obrigatórios
            if not mesano:
                flash('Por favor, informe o mês/ano de referência.', 'danger')
                return redirect(url_for('sumov.evidencias_nova'))

            if not descricao:
                flash('Por favor, informe a descrição.', 'danger')
                return redirect(url_for('sumov.evidencias_nova'))

            # Converter valor - remover formatação brasileira
            try:
                # Remove pontos de milhar e troca vírgula por ponto
                valor_str = valor_str.replace('.', '').replace(',', '.')
                valor = Decimal(valor_str) if valor_str else Decimal('0')

                # MODIFICAÇÃO: Aceita valores negativos, apenas impede zero
                if valor == 0:
                    flash('Por favor, informe um valor diferente de zero.', 'danger')
                    return redirect(url_for('sumov.evidencias_nova'))
            except:
                flash('Valor inválido. Use o formato: 1.234,56', 'danger')
                return redirect(url_for('sumov.evidencias_nova'))

            # Converter MESANO de MM/YYYY para date
            data_mesano = None
            if '/' in mesano:
                partes = mesano.split('/')
                if len(partes) == 2:
                    try:
                        mes = int(partes[0])
                        ano = int(partes[1])
                        # Criar data com primeiro dia do mês
                        data_mesano = date(ano, mes, 1)
                    except:
                        flash('Mês/Ano inválido. Use o formato MM/YYYY', 'danger')
                        return redirect(url_for('sumov.evidencias_nova'))

            # Converter NR_CONTRATO para Decimal ou None
            nr_contrato_decimal = None
            if nr_contrato and nr_contrato.replace(' ', '').isdigit():
                nr_contrato_decimal = Decimal(nr_contrato.replace(' ', ''))

            # Converter ID_ITEM para int ou None
            id_item_int = None
            if id_item and id_item.isdigit():
                id_item_int = int(id_item)

            # Criar nova evidência diretamente no banco
            nova_evidencia = EvidenciasSumov(
                NR_CONTRATO=nr_contrato_decimal,
                MESANO=data_mesano,
                VALOR=valor,
                DESCRICAO=descricao[:150],  # Limitar a 150 caracteres
                ID_ITEM=id_item_int
            )

            db.session.add(nova_evidencia)
            db.session.commit()

            # Registrar log de auditoria
            registrar_log(
                acao='criar',
                entidade='evidencia_sumov',
                entidade_id=nova_evidencia.ID,
                descricao=f'Nova evidência criada: {mesano} - Valor R$ {valor}'
            )

            flash('Evidência cadastrada com sucesso!', 'success')
            return redirect(url_for('sumov.evidencias_lista'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao cadastrar evidência: {str(e)}', 'danger')
            return redirect(url_for('sumov.evidencias_nova'))

    # GET - Exibe o formulário
    return render_template('sumov/evidencias/nova.html')


@sumov_bp.route('/evidencias/editar/<int:id>', methods=['GET', 'POST'])
@login_required
def evidencias_editar(id):
    """Editar evidência existente no banco"""
    # Buscar evidência diretamente do banco
    evidencia = EvidenciasSumov.buscar_por_id(id)
    if not evidencia:
        flash('Evidência não encontrada.', 'danger')
        return redirect(url_for('sumov.evidencias_lista'))

    if request.method == 'POST':
        try:
            # Capturar dados antigos para auditoria
            dados_antigos = {
                'nr_contrato': str(int(evidencia.NR_CONTRATO)) if evidencia.NR_CONTRATO else None,
                'mesano': evidencia.formatar_mesano(),
                'valor': float(evidencia.VALOR) if evidencia.VALOR else 0,
                'descricao': evidencia.DESCRICAO,
                'id_item': evidencia.ID_ITEM
            }

            # Capturar novos dados
            nr_contrato = request.form.get('nr_contrato', '').strip()
            mesano = request.form.get('mesano', '').strip()
            valor_str = request.form.get('valor', '0').strip()
            descricao_nova = request.form.get('descricao', '').strip()
            id_item = request.form.get('id_item', '').strip()

            # Validações
            if not mesano:
                flash('Por favor, informe o mês/ano de referência.', 'danger')
                return render_template('sumov/evidencias/editar.html', evidencia=evidencia)

            if not descricao_nova:
                flash('Por favor, informe a descrição.', 'danger')
                return render_template('sumov/evidencias/editar.html', evidencia=evidencia)

            # Converter valor - remover formatação brasileira
            try:
                # Remove pontos de milhar e troca vírgula por ponto
                valor_str = valor_str.replace('.', '').replace(',', '.')
                valor_novo = Decimal(valor_str) if valor_str else Decimal('0')

                # MODIFICAÇÃO: Aceita valores negativos, apenas impede zero
                if valor_novo == 0:
                    flash('Por favor, informe um valor diferente de zero.', 'danger')
                    return render_template('sumov/evidencias/editar.html', evidencia=evidencia)
            except:
                flash('Valor inválido. Use o formato: 1.234,56', 'danger')
                return render_template('sumov/evidencias/editar.html', evidencia=evidencia)

            # Converter MESANO de MM/YYYY para date
            if '/' in mesano:
                partes = mesano.split('/')
                if len(partes) == 2:
                    try:
                        mes = int(partes[0])
                        ano = int(partes[1])
                        evidencia.MESANO = date(ano, mes, 1)
                    except:
                        flash('Mês/Ano inválido. Use o formato MM/YYYY', 'danger')
                        return render_template('sumov/evidencias/editar.html', evidencia=evidencia)

            # Converter NR_CONTRATO para Decimal ou None
            if nr_contrato and nr_contrato.replace(' ', '').isdigit():
                evidencia.NR_CONTRATO = Decimal(nr_contrato.replace(' ', ''))
            else:
                evidencia.NR_CONTRATO = None

            # Converter ID_ITEM para int ou None
            if id_item and id_item.isdigit():
                evidencia.ID_ITEM = int(id_item)
            else:
                evidencia.ID_ITEM = None

            # Atualizar outros campos
            evidencia.VALOR = valor_novo
            evidencia.DESCRICAO = descricao_nova[:150]  # Limitar a 150 caracteres

            # Salvar alterações no banco
            db.session.commit()

            # Registrar log de auditoria
            dados_novos = {
                'nr_contrato': str(int(evidencia.NR_CONTRATO)) if evidencia.NR_CONTRATO else None,
                'mesano': evidencia.formatar_mesano(),
                'valor': float(evidencia.VALOR) if evidencia.VALOR else 0,
                'descricao': evidencia.DESCRICAO,
                'id_item': evidencia.ID_ITEM
            }

            registrar_log(
                acao='editar',
                entidade='evidencia_sumov',
                entidade_id=evidencia.ID,
                descricao=f'Evidência editada: ID {evidencia.ID}',
                dados_antigos=dados_antigos,
                dados_novos=dados_novos
            )

            flash('Evidência atualizada com sucesso!', 'success')
            return redirect(url_for('sumov.evidencias_lista'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao atualizar evidência: {str(e)}', 'danger')
            return render_template('sumov/evidencias/editar.html', evidencia=evidencia)

    return render_template('sumov/evidencias/editar.html', evidencia=evidencia)

@sumov_bp.route('/evidencias/excluir/<int:id>')
@login_required
def evidencias_excluir(id):
    """Excluir evidência do banco (delete real)"""
    try:
        # Buscar evidência no banco
        evidencia = EvidenciasSumov.buscar_por_id(id)
        if not evidencia:
            flash('Evidência não encontrada.', 'danger')
            return redirect(url_for('sumov.evidencias_lista'))

        # Guardar informações para o log antes de deletar
        info_evidencia = f"ID {evidencia.ID} - {evidencia.formatar_mesano()} - R$ {evidencia.VALOR}"

        # Deletar do banco (delete real)
        db.session.delete(evidencia)
        db.session.commit()

        # Registrar log
        registrar_log(
            acao='excluir',
            entidade='evidencia_sumov',
            entidade_id=id,
            descricao=f'Evidência excluída: {info_evidencia}'
        )

        flash('Evidência excluída com sucesso!', 'success')

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao excluir evidência: {str(e)}', 'danger')

    return redirect(url_for('sumov.evidencias_lista'))


@sumov_bp.route('/despesas-pagamentos/analise', methods=['GET'])
@login_required
def analise_pagamentos():
    """Página de análise de pagamentos por mês/ano e item de serviço"""
    # Buscar todos os itens de serviço permitidos
    itens_servico = OcorrenciasMovItemServico.listar_itens_permitidos()

    # Buscar todas as datas distintas de DT_LANCAMENTO_PAGAMENTO para montar o select de mês/ano
    datas_disponiveis = db.session.query(
        db.func.year(DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO).label('ano'),
        db.func.month(DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO).label('mes')
    ).filter(
        DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO.isnot(None)
    ).distinct().order_by(
        db.text('ano DESC, mes DESC')
    ).all()

    # Formatar datas para exibição
    meses_anos = []
    meses_nomes = {
        1: 'Janeiro', 2: 'Fevereiro', 3: 'Março', 4: 'Abril',
        5: 'Maio', 6: 'Junho', 7: 'Julho', 8: 'Agosto',
        9: 'Setembro', 10: 'Outubro', 11: 'Novembro', 12: 'Dezembro'
    }

    for data in datas_disponiveis:
        meses_anos.append({
            'ano': data.ano,
            'mes': data.mes,
            'label': f"{meses_nomes[data.mes]} de {data.ano}"
        })

    return render_template('sumov/despesas_pagamentos/analise_pagamentos.html',
                           itens_servico=itens_servico,
                           meses_anos=meses_anos)


@sumov_bp.route('/despesas-pagamentos/analise/buscar', methods=['POST'])
@login_required
def buscar_analise_pagamentos():
    """Busca dados de pagamentos filtrados por mês/ano e itens de serviço"""
    try:
        data = request.get_json()

        mes = int(data.get('mes'))
        ano = int(data.get('ano'))
        itens_selecionados = data.get('itens', [])

        if not itens_selecionados:
            return jsonify({'erro': 'Selecione pelo menos um item de serviço'}), 400

        # Converter itens para inteiros
        itens_selecionados = [int(item) for item in itens_selecionados]

        # Buscar registros SUMOV usando DT_LANCAMENTO_PAGAMENTO
        registros_sumov = DespesasAnalitico.query.filter(
            db.func.year(DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO) == ano,
            db.func.month(DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO) == mes,
            DespesasAnalitico.ID_ITEM_SERVICO.in_(itens_selecionados),
            DespesasAnalitico.NO_ORIGEM_REGISTRO == 'SUMOV'
        ).all()

        # Buscar registros SISGEA usando DT_LANCAMENTO_PAGAMENTO
        registros_sisgea = DespesasAnalitico.query.filter(
            db.func.year(DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO) == ano,
            db.func.month(DespesasAnalitico.DT_LANCAMENTO_PAGAMENTO) == mes,
            DespesasAnalitico.ID_ITEM_SERVICO.in_(itens_selecionados),
            DespesasAnalitico.NO_ORIGEM_REGISTRO == 'SISGEA'
        ).all()

        # Calcular estatísticas SUMOV
        total_sumov = Decimal('0')
        contratos_unicos_sumov = set()
        itens_agrupados_sumov = {}

        for registro in registros_sumov:
            valor = registro.VR_DESPESA if registro.VR_DESPESA else Decimal('0')
            total_sumov += valor
            contratos_unicos_sumov.add(registro.NR_CONTRATO)

            # Agrupar por item de serviço
            item = registro.DSC_ITEM_SERVICO or 'Sem descrição'
            if item not in itens_agrupados_sumov:
                itens_agrupados_sumov[item] = {'quantidade': 0, 'valor_total': Decimal('0')}
            itens_agrupados_sumov[item]['quantidade'] += 1
            itens_agrupados_sumov[item]['valor_total'] += valor

        # Calcular estatísticas SISGEA
        total_sisgea = Decimal('0')
        contratos_unicos_sisgea = set()
        itens_agrupados_sisgea = {}

        for registro in registros_sisgea:
            valor = registro.VR_DESPESA if registro.VR_DESPESA else Decimal('0')
            total_sisgea += valor
            contratos_unicos_sisgea.add(registro.NR_CONTRATO)

            # Agrupar por item de serviço
            item = registro.DSC_ITEM_SERVICO or 'Sem descrição'
            if item not in itens_agrupados_sisgea:
                itens_agrupados_sisgea[item] = {'quantidade': 0, 'valor_total': Decimal('0')}
            itens_agrupados_sisgea[item]['quantidade'] += 1
            itens_agrupados_sisgea[item]['valor_total'] += valor

        # Formatar itens agrupados SUMOV
        itens_formatados_sumov = []
        for item, dados in itens_agrupados_sumov.items():
            itens_formatados_sumov.append({
                'item': item,
                'quantidade': dados['quantidade'],
                'valor_total': float(dados['valor_total']),
                'valor_total_formatado': f"R$ {dados['valor_total']:,.2f}".replace(",", "X").replace(".", ",").replace(
                    "X", ".")
            })

        # Formatar itens agrupados SISGEA
        itens_formatados_sisgea = []
        for item, dados in itens_agrupados_sisgea.items():
            itens_formatados_sisgea.append({
                'item': item,
                'quantidade': dados['quantidade'],
                'valor_total': float(dados['valor_total']),
                'valor_total_formatado': f"R$ {dados['valor_total']:,.2f}".replace(",", "X").replace(".", ",").replace(
                    "X", ".")
            })

        return jsonify({
            'sumov': {
                'total': float(total_sumov),
                'total_formatado': f"R$ {total_sumov:,.2f}".replace(",", "X").replace(".", ",").replace("X", "."),
                'quantidade_registros': len(registros_sumov),
                'quantidade_contratos': len(contratos_unicos_sumov),
                'itens': itens_formatados_sumov
            },
            'sisgea': {
                'total': float(total_sisgea),
                'total_formatado': f"R$ {total_sisgea:,.2f}".replace(",", "X").replace(".", ",").replace("X", "."),
                'quantidade_registros': len(registros_sisgea),
                'quantidade_contratos': len(contratos_unicos_sisgea),
                'itens': itens_formatados_sisgea
            }
        })

    except Exception as e:
        return jsonify({'erro': str(e)}), 500


# ==================== DELIBERAÇÃO DE PAGAMENTO ====================

@sumov_bp.route('/deliberacao-pagamento')
@login_required
def deliberacao_pagamento():
    """Dashboard do sistema de Deliberação de Pagamento com lista de deliberações e filtros"""
    try:
        from datetime import datetime
        from app.models.usuario import Empregado  # Importar o modelo Empregado

        # Capturar parâmetros de filtro
        filtro_contrato = request.args.get('filtro_contrato', '').strip()
        filtro_analista = request.args.get('filtro_analista', '').strip()
        filtro_status = request.args.get('filtro_status', '').strip()

        # Construir query base
        query = DeliberacaoPagamento.query.filter(
            DeliberacaoPagamento.DELETED_AT.is_(None)
        )

        # Aplicar filtros
        if filtro_contrato:
            query = query.filter(DeliberacaoPagamento.NU_CONTRATO.like(f'%{filtro_contrato}%'))

        if filtro_analista:
            query = query.filter(DeliberacaoPagamento.COLABORADOR_ANALISOU == filtro_analista)

        if filtro_status:
            query = query.filter(DeliberacaoPagamento.STATUS_DOCUMENTO == filtro_status)

        # Ordenar e buscar
        deliberacoes = query.order_by(DeliberacaoPagamento.CREATED_AT.desc()).all()

        # ===== NOVO: Buscar TODOS os empregados da GEADI =====
        # Busca todos que têm sgSetor = 'GEADI' e estão ativos (fkStatus = 1)
        empregados_geadi = Empregado.query.filter(
            Empregado.sgSetor == 'GEADI',
            Empregado.fkStatus == 1  # Apenas ativos
        ).order_by(Empregado.nmPessoa).all()

        # Lista de nomes dos analistas da GEADI
        lista_analistas = [emp.nmPessoa for emp in empregados_geadi if emp.nmPessoa]
        # Remove duplicados e ordena (pode haver registros duplicados por data de referência)
        lista_analistas = sorted(list(set(lista_analistas)))

        # Buscar valores distintos para status
        status_distintos = db.session.query(
            distinct(DeliberacaoPagamento.STATUS_DOCUMENTO)
        ).filter(
            DeliberacaoPagamento.DELETED_AT.is_(None),
            DeliberacaoPagamento.STATUS_DOCUMENTO.isnot(None)
        ).order_by(DeliberacaoPagamento.STATUS_DOCUMENTO).all()

        # Transformar em lista simples
        lista_status = [s[0] for s in status_distintos if s[0]]

        return render_template('sumov/deliberacao_pagamento/index.html',
                               deliberacoes=deliberacoes,
                               data_hoje=datetime.now().strftime('%d/%m/%Y'),
                               lista_analistas=lista_analistas,
                               lista_status=lista_status,
                               filtro_contrato=filtro_contrato,
                               filtro_analista=filtro_analista,
                               filtro_status=filtro_status)
    except Exception as e:
        from datetime import datetime
        flash(f'Erro ao carregar deliberações: {str(e)}', 'danger')
        return render_template('sumov/deliberacao_pagamento/index.html',
                               deliberacoes=[],
                               data_hoje=datetime.now().strftime('%d/%m/%Y'),
                               lista_analistas=[],
                               lista_status=[],
                               filtro_contrato='',
                               filtro_analista='',
                               filtro_status='')


# =====================================================================================
# DELIBERAÇÃO DE PAGAMENTO - SELEÇÃO DE UM OU MAIS CÁLCULOS DO SISCALCULO
# Um "cálculo" do SISCalculo é identificado por IMOVEL + DT_ATUALIZACAO + ID_INDICE_ECONOMICO
# (é a mesma chave que o motor do SISCalculo usa para apagar/reprocessar).
# =====================================================================================

def _dlp_decimal(valor):
    """Converte qualquer valor numérico para Decimal (None -> 0)"""
    if valor is None:
        return Decimal('0')
    if isinstance(valor, Decimal):
        return valor
    return Decimal(str(valor))


def _dlp_arredondar(valor):
    """Arredonda para 2 casas com ROUND_HALF_UP (padrão do SISCalculo)"""
    from decimal import ROUND_HALF_UP
    return _dlp_decimal(valor).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)


def _dlp_valor_br(valor_str, nome_campo):
    """Converte 'R$ 1.234,56' em Decimal. Vazio -> None. Inválido -> ValueError"""
    from decimal import InvalidOperation
    if not valor_str:
        return None
    limpo = valor_str.replace('R$', '').replace('.', '').replace(',', '.').strip()
    if not limpo:
        return None
    try:
        return Decimal(limpo)
    except InvalidOperation:
        raise ValueError(f'{nome_campo} inválido.')


def _dlp_para_data(valor):
    """Garante objeto date (pyodbc pode devolver date, datetime ou string)"""
    if valor is None:
        return None
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    texto = str(valor).strip()[:10]
    for formato in ('%Y-%m-%d', '%d/%m/%Y', '%Y%m%d'):
        try:
            return datetime.strptime(texto, formato).date()
        except ValueError:
            continue
    return None


def _dlp_montar_chave(dt_atualizacao, id_indice):
    """Chave de um cálculo: 'AAAA-MM-DD|ID_INDICE'"""
    return f"{_dlp_para_data(dt_atualizacao).strftime('%Y-%m-%d')}|{int(id_indice)}"


def _dlp_ler_chave(chave):
    """Lê 'AAAA-MM-DD|ID_INDICE' e devolve (date, int) ou None"""
    partes = (chave or '').split('|')
    if len(partes) != 2:
        return None
    try:
        return datetime.strptime(partes[0].strip(), '%Y-%m-%d').date(), int(partes[1].strip())
    except ValueError:
        return None


def _dlp_nomes_indices():
    """Dicionário {ID_INDICE_ECONOMICO: DSC_INDICE_ECONOMICO} vindo da PAR023"""
    from app.models.siscalculo import ParamIndicesEconomicos
    return {i.ID_INDICE_ECONOMICO: i.DSC_INDICE_ECONOMICO for i in ParamIndicesEconomicos.query.all()}


def _dlp_honorarios_por_percentual(lista_calculos):
    """
    Agrupa os honorários por percentual (ex.: 10% e 20% aparecem separados).
    Cada item da lista precisa ter: perc_honorarios, valor_divida, valor_honorarios, valor_com_honorarios.
    """
    grupos = {}
    for calc in lista_calculos:
        perc = _dlp_arredondar(calc.get('perc_honorarios'))
        if perc not in grupos:
            grupos[perc] = {
                'perc_honorarios': float(perc),
                'qtd_calculos': 0,
                'valor_divida': Decimal('0'),
                'valor_honorarios': Decimal('0'),
                'valor_com_honorarios': Decimal('0')
            }
        grupos[perc]['qtd_calculos'] += 1
        grupos[perc]['valor_divida'] += _dlp_decimal(calc.get('valor_divida'))
        grupos[perc]['valor_honorarios'] += _dlp_decimal(calc.get('valor_honorarios'))
        grupos[perc]['valor_com_honorarios'] += _dlp_decimal(calc.get('valor_com_honorarios'))

    resultado = []
    for perc in sorted(grupos.keys()):
        g = grupos[perc]
        resultado.append({
            'perc_honorarios': g['perc_honorarios'],
            'qtd_calculos': g['qtd_calculos'],
            'valor_divida': float(g['valor_divida']),
            'valor_honorarios': float(g['valor_honorarios']),
            'valor_com_honorarios': float(g['valor_com_honorarios'])
        })
    return resultado


def _dlp_listar_calculos_siscalculo(contrato):
    """
    Lista TODOS os cálculos (DT_ATUALIZACAO + ÍNDICE) do contrato no SISCalculo,
    considerando somente parcelas não prescritas. Antes só a última DT_ATUALIZACAO era lida.
    """
    sql = text("""
        SELECT
            C.[DT_ATUALIZACAO],
            C.[ID_INDICE_ECONOMICO],
            COUNT(*)                AS QTD_PARCELAS,
            SUM(C.[VR_TOTAL])       AS VR_DIVIDA,
            MAX(C.[PERC_HONORARIOS]) AS PERC_HONORARIOS,
            MIN(C.[DT_VENCIMENTO])  AS DT_VENC_INICIO,
            MAX(C.[DT_VENCIMENTO])  AS DT_VENC_FIM
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB031_SISCALCULO_CALCULOS] C
        WHERE C.[IMOVEL] = :contrato
          AND C.[PRESCRITO] = 0
        GROUP BY C.[DT_ATUALIZACAO], C.[ID_INDICE_ECONOMICO]
        ORDER BY C.[ID_INDICE_ECONOMICO], C.[DT_ATUALIZACAO] DESC
    """)
    linhas = db.session.execute(sql, {'contrato': contrato}).fetchall()
    if not linhas:
        return []

    nomes = _dlp_nomes_indices()

    # Quantos cálculos existem por índice (para avisar o usuário que pode somar)
    qtd_por_indice = {}
    for row in linhas:
        qtd_por_indice[row[1]] = qtd_por_indice.get(row[1], 0) + 1

    calculos = []
    for row in linhas:
        dt_atualizacao = _dlp_para_data(row[0])
        id_indice = int(row[1])
        vr_divida = _dlp_arredondar(row[3])
        perc = _dlp_arredondar(row[4])
        vr_honorarios = _dlp_arredondar(vr_divida * perc / Decimal('100'))
        vr_total = vr_divida + vr_honorarios
        dt_inicio = _dlp_para_data(row[5])
        dt_fim = _dlp_para_data(row[6])

        calculos.append({
            'chave': _dlp_montar_chave(dt_atualizacao, id_indice),
            'dt_atualizacao': dt_atualizacao.strftime('%Y-%m-%d'),
            'dt_atualizacao_br': dt_atualizacao.strftime('%d/%m/%Y'),
            'id_indice': id_indice,
            'nome_indice': nomes.get(id_indice, f'Índice {id_indice}'),
            'qtd_parcelas': int(row[2] or 0),
            'qtd_calculos_mesmo_indice': qtd_por_indice.get(row[1], 1),
            'valor_divida': float(vr_divida),
            'perc_honorarios': float(perc),
            'valor_honorarios': float(vr_honorarios),
            'valor_com_honorarios': float(vr_total),
            'dt_vencimento_inicio': dt_inicio.strftime('%Y-%m-%d') if dt_inicio else None,
            'dt_vencimento_fim': dt_fim.strftime('%Y-%m-%d') if dt_fim else None
        })
    return calculos


def _dlp_tipos_parcela_calculo(contrato, dt_atualizacao, id_indice):
    """Totais por tipo de parcela (não prescritas) de UM cálculo"""
    sql = text("""
        SELECT
            C.[ID_TIPO],
            T.[DSC_TIPO],
            COUNT(*)          AS QUANTIDADE,
            SUM(C.[VR_TOTAL]) AS VALOR_TOTAL
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB031_SISCALCULO_CALCULOS] C
        INNER JOIN [BDDASHBOARDBI].[BDG].[MOV_TB038_TIPO_PARCELA] T
            ON T.[ID_TIPO] = C.[ID_TIPO]
        WHERE C.[IMOVEL] = :contrato
          AND C.[DT_ATUALIZACAO] = :dt_atualizacao
          AND C.[ID_INDICE_ECONOMICO] = :id_indice
          AND C.[PRESCRITO] = 0
        GROUP BY C.[ID_TIPO], T.[DSC_TIPO]
        ORDER BY C.[ID_TIPO]
    """)
    linhas = db.session.execute(sql, {
        'contrato': contrato,
        'dt_atualizacao': dt_atualizacao,
        'id_indice': id_indice
    }).fetchall()
    return [
        {
            'id_tipo': int(r[0]),
            'descricao': r[1],
            'quantidade': int(r[2] or 0),
            'valor_total': _dlp_decimal(r[3])
        }
        for r in linhas
    ]


def _dlp_somar_tipos_parcela(listas_tipos):
    """Soma várias listas de tipos de parcela em uma só (agrupando por ID_TIPO)"""
    acumulado = {}
    for lista in listas_tipos:
        for t in lista:
            if t['id_tipo'] not in acumulado:
                acumulado[t['id_tipo']] = {
                    'id_tipo': t['id_tipo'],
                    'descricao': t['descricao'],
                    'tipo': t['descricao'],
                    'quantidade': 0,
                    'valor_total': Decimal('0')
                }
            acumulado[t['id_tipo']]['quantidade'] += t['quantidade']
            acumulado[t['id_tipo']]['valor_total'] += _dlp_decimal(t['valor_total'])

    resultado = []
    for id_tipo in sorted(acumulado.keys()):
        item = acumulado[id_tipo]
        item['valor_total'] = float(item['valor_total'])
        resultado.append(item)
    return resultado


def _dlp_consolidar_calculos(contrato, chaves):
    """
    Consolida os cálculos escolhidos (todos do MESMO índice).
    Tudo é recalculado aqui a partir do banco: o front só envia as chaves.
    Retorna dict com os detalhes de cada cálculo + os totais somados.
    Lança ValueError com mensagem amigável quando a seleção é inválida.
    """
    # 1) Ler e validar as chaves recebidas (sem repetição, mantendo a ordem)
    selecionados = []
    for chave in chaves or []:
        lida = _dlp_ler_chave(chave)
        if lida and lida not in selecionados:
            selecionados.append(lida)

    if not selecionados:
        raise ValueError('Selecione pelo menos um cálculo do SISCalculo.')

    indices_escolhidos = set(id_indice for _, id_indice in selecionados)
    if len(indices_escolhidos) > 1:
        raise ValueError('Só é possível somar cálculos do MESMO índice econômico.')

    # 2) Conferir se os cálculos existem para o contrato
    disponiveis = {c['chave']: c for c in _dlp_listar_calculos_siscalculo(contrato)}
    calculos = []
    for dt_atualizacao, id_indice in selecionados:
        chave = _dlp_montar_chave(dt_atualizacao, id_indice)
        if chave not in disponiveis:
            raise ValueError(
                f'Cálculo de {dt_atualizacao.strftime("%d/%m/%Y")} não encontrado no SISCalculo para este contrato.'
            )
        calculos.append(dict(disponiveis[chave]))

    # Ordena do cálculo mais antigo para o mais recente
    calculos.sort(key=lambda c: c['dt_atualizacao'])

    sql_cotas = text("""
        SELECT SUM([VR_COTA]), COUNT(*)
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB030_SISCALCULO_DADOS]
        WHERE [IMOVEL] = :contrato
          AND [DT_ATUALIZACAO] = :dt_atualizacao
    """)
    sql_prescrito = text("""
        SELECT SUM([VR_COTA]), COUNT(*)
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB032_SISCALCULO_PRESCRICOES]
        WHERE [IMOVEL] = :contrato
          AND [DT_ATUALIZACAO] = :dt_atualizacao
          AND [ID_INDICE_ECONOMICO] = :id_indice
    """)
    sql_periodo_prescricao = text("""
        SELECT TOP 1 [PERIODO_PRESCRICAO]
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB032_SISCALCULO_PRESCRICOES]
        WHERE [IMOVEL] = :contrato
          AND [DT_ATUALIZACAO] = :dt_atualizacao
          AND [ID_INDICE_ECONOMICO] = :id_indice
        ORDER BY [DT_VENCIMENTO] DESC
    """)

    tot_cotas = Decimal('0')
    tot_qtd_cotas = 0
    tot_sem_honorarios = Decimal('0')
    tot_honorarios = Decimal('0')
    tot_com_honorarios = Decimal('0')
    tot_prescrito = Decimal('0')
    tot_qtd_prescrito = 0
    periodos_prescritos = []
    datas_inicio = []
    datas_fim = []
    listas_tipos = []

    for numero, calc in enumerate(calculos, start=1):
        dt_atualizacao = _dlp_para_data(calc['dt_atualizacao'])
        params = {'contrato': contrato, 'dt_atualizacao': dt_atualizacao, 'id_indice': calc['id_indice']}

        # Valor da dívida do SISCalculo (soma das cotas importadas para este cálculo)
        r_cotas = db.session.execute(sql_cotas, params).fetchone()
        vr_cotas = _dlp_arredondar(r_cotas[0]) if r_cotas and r_cotas[0] is not None else Decimal('0')
        qtd_cotas = int(r_cotas[1] or 0) if r_cotas else 0

        # Parcelas prescritas deste cálculo
        r_presc = db.session.execute(sql_prescrito, params).fetchone()
        vr_presc = _dlp_arredondar(r_presc[0]) if r_presc and r_presc[0] is not None else Decimal('0')
        qtd_presc = int(r_presc[1] or 0) if r_presc else 0

        r_periodo = db.session.execute(sql_periodo_prescricao, params).fetchone()
        periodo_presc = r_periodo[0] if r_periodo and r_periodo[0] else None
        if periodo_presc and periodo_presc not in periodos_prescritos:
            periodos_prescritos.append(periodo_presc)

        # Tipos de parcela deste cálculo
        tipos = _dlp_tipos_parcela_calculo(contrato, dt_atualizacao, calc['id_indice'])
        listas_tipos.append(tipos)

        calc['numero'] = numero
        calc['valor_cotas'] = float(vr_cotas)
        calc['qtd_cotas'] = qtd_cotas
        calc['valor_prescrito'] = float(vr_presc)
        calc['qtd_prescrito'] = qtd_presc
        calc['periodo_prescricao'] = periodo_presc
        calc['totais_por_tipo'] = [
            {'id_tipo': t['id_tipo'], 'descricao': t['descricao'], 'quantidade': t['quantidade'],
             'valor_total': float(t['valor_total'])}
            for t in tipos
        ]

        tot_cotas += vr_cotas
        tot_qtd_cotas += qtd_cotas
        tot_sem_honorarios += _dlp_decimal(calc['valor_divida'])
        tot_honorarios += _dlp_decimal(calc['valor_honorarios'])
        tot_com_honorarios += _dlp_decimal(calc['valor_com_honorarios'])
        tot_prescrito += vr_presc
        tot_qtd_prescrito += qtd_presc
        if calc['dt_vencimento_inicio']:
            datas_inicio.append(calc['dt_vencimento_inicio'])
        if calc['dt_vencimento_fim']:
            datas_fim.append(calc['dt_vencimento_fim'])

    # Período de cobrança (menor e maior vencimento das cotas dos cálculos escolhidos)
    sql_periodo_cobranca = text("""
        SELECT MIN([DT_VENCIMENTO]), MAX([DT_VENCIMENTO])
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB030_SISCALCULO_DADOS]
        WHERE [IMOVEL] = :contrato
          AND [DT_ATUALIZACAO] = :dt_atualizacao
    """)
    for calc in calculos:
        r = db.session.execute(sql_periodo_cobranca, {
            'contrato': contrato,
            'dt_atualizacao': _dlp_para_data(calc['dt_atualizacao'])
        }).fetchone()
        if r and r[0]:
            datas_inicio.append(_dlp_para_data(r[0]).strftime('%Y-%m-%d'))
        if r and r[1]:
            datas_fim.append(_dlp_para_data(r[1]).strftime('%Y-%m-%d'))

    percentuais = sorted(set(_dlp_arredondar(c['perc_honorarios']) for c in calculos))

    return {
        'id_indice': calculos[0]['id_indice'],
        'nome_indice': calculos[0]['nome_indice'],
        'qtd_calculos': len(calculos),
        'calculos': calculos,
        'valor_cotas': float(tot_cotas),
        'qtd_cotas': tot_qtd_cotas,
        'valor_sem_honorarios': float(tot_sem_honorarios),
        'valor_honorarios': float(tot_honorarios),
        'valor_com_honorarios': float(tot_com_honorarios),
        # Percentual único só quando todos os cálculos usam o mesmo; senão fica None
        'perc_honorarios_unico': float(percentuais[0]) if len(percentuais) == 1 else None,
        'honorarios_por_percentual': _dlp_honorarios_por_percentual(calculos),
        'valor_prescrito': float(tot_prescrito),
        'qtd_prescrito': tot_qtd_prescrito,
        'periodo_prescricao': ' | '.join(periodos_prescritos) if periodos_prescritos else None,
        'dt_periodo_cobranca_inicio': min(datas_inicio) if datas_inicio else None,
        'dt_periodo_cobranca_fim': max(datas_fim) if datas_fim else None,
        'totais_por_tipo': _dlp_somar_tipos_parcela(listas_tipos)
    }


def _dlp_calculos_gravados_para_tela(deliberacao):
    """
    Monta a lista de cálculos da deliberação para a tela de edição (somente leitura).
    Se a deliberação é antiga (sem linhas na MOV_TB062), usa os campos da própria MOV_TB033.
    """
    from app.models.deliberacao_pagamento import DeliberacaoPagamentoCalculo

    registros = DeliberacaoPagamentoCalculo.listar_por_contrato(deliberacao.NU_CONTRATO)
    calculos = []

    if registros:
        for numero, r in enumerate(registros, start=1):
            calculos.append({
                'numero': numero,
                'legado': False,
                'dt_atualizacao': r.DT_ATUALIZACAO_SISCALCULO,
                'id_indice': r.ID_INDICE_ECONOMICO,
                'nome_indice': r.DSC_INDICE_ECONOMICO or f'Índice {r.ID_INDICE_ECONOMICO}',
                'qtd_parcelas': r.QTD_PARCELAS or 0,
                'valor_cotas': float(r.VR_DIVIDA_SISCALCULO or 0),
                'valor_divida': float(r.VR_DIVIDA_SEM_HONORARIOS or 0),
                'perc_honorarios': float(r.PERC_HONORARIOS or 0),
                'valor_honorarios': float(r.VR_HONORARIOS or 0),
                'valor_com_honorarios': float(r.VR_TOTAL_COM_HONORARIOS or 0),
                'valor_prescrito': float(r.VR_PRESCRITO or 0),
                'dt_vencimento_inicio': r.DT_VENCIMENTO_INICIO,
                'dt_vencimento_fim': r.DT_VENCIMENTO_FIM
            })
        return calculos

    # Deliberação antiga: 1 cálculo, montado com os dados já gravados na MOV_TB033
    if deliberacao.VR_DEBITO_CALCULADO_EMGEA is not None:
        vr_total = float(deliberacao.VR_DEBITO_CALCULADO_EMGEA or 0)
        vr_honor = float(deliberacao.VR_HONORARIOS_EMGEA or 0)
        calculos.append({
            'numero': 1,
            'legado': True,
            'dt_atualizacao': deliberacao.DT_CALCULO_EMGEA,
            'id_indice': None,
            'nome_indice': deliberacao.INDICE_DEBITO_EMGEA or '-',
            'qtd_parcelas': None,
            'valor_cotas': float(deliberacao.VR_DIVIDA_CONDOMINIO_1 or 0),
            'valor_divida': vr_total - vr_honor,
            'perc_honorarios': float(deliberacao.PERC_HONORARIOS_EMGEA or 0),
            'valor_honorarios': vr_honor,
            'valor_com_honorarios': vr_total,
            'valor_prescrito': float(deliberacao.VR_DEBITO_EXCLUIDO_PRESCRITAS or 0),
            'dt_vencimento_inicio': None,
            'dt_vencimento_fim': None
        })
    return calculos


def _dlp_totais_por_tipo_deliberacao(deliberacao, calculos=None):
    """
    Resumo por tipo de parcela da deliberação, SOMANDO todos os cálculos do SISCalculo
    gravados na MOV_TB062 (só parcelas não prescritas).
    Deliberação antiga (sem MOV_TB062): usa o último cálculo do índice gravado na MOV_TB033.
    Usado pela tela de edição e pelo PDF, para os dois mostrarem o mesmo resultado.
    """
    contrato = deliberacao.NU_CONTRATO
    if calculos is None:
        calculos = _dlp_calculos_gravados_para_tela(deliberacao)

    calculos_novos = [c for c in calculos if not c['legado'] and c['dt_atualizacao'] and c['id_indice']]
    if calculos_novos:
        listas = [
            _dlp_tipos_parcela_calculo(contrato, _dlp_para_data(c['dt_atualizacao']), c['id_indice'])
            for c in calculos_novos
        ]
        return _dlp_somar_tipos_parcela(listas)

    if not deliberacao.INDICE_DEBITO_EMGEA:
        return []

    from app.models.siscalculo import ParamIndicesEconomicos
    indice_obj = ParamIndicesEconomicos.query.filter(
        ParamIndicesEconomicos.DSC_INDICE_ECONOMICO.contains(deliberacao.INDICE_DEBITO_EMGEA.split(' - ')[0])
    ).first()
    if not indice_obj:
        return []

    sql_ultima = text("""
        SELECT MAX([DT_ATUALIZACAO])
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB031_SISCALCULO_CALCULOS]
        WHERE [IMOVEL] = :contrato
          AND [ID_INDICE_ECONOMICO] = :id_indice
    """)
    r = db.session.execute(sql_ultima, {
        'contrato': contrato,
        'id_indice': indice_obj.ID_INDICE_ECONOMICO
    }).fetchone()
    if not r or not r[0]:
        return []

    return _dlp_somar_tipos_parcela([
        _dlp_tipos_parcela_calculo(contrato, _dlp_para_data(r[0]), indice_obj.ID_INDICE_ECONOMICO)
    ])


@sumov_bp.route('/deliberacao-pagamento/consolidar-calculos', methods=['POST'])
@login_required
def deliberacao_pagamento_consolidar_calculos():
    """
    Recebe o contrato e as chaves dos cálculos marcados e devolve,
    calculado no backend, o detalhe de cada cálculo e a soma de todos.
    """
    try:
        dados = request.get_json() or {}
        contrato = (dados.get('contrato') or '').strip()
        chaves = dados.get('calculos') or []

        if not contrato:
            return jsonify({'success': False, 'message': 'Contrato não informado.'}), 400

        consolidado = _dlp_consolidar_calculos(contrato, chaves)
        return jsonify({'success': True, 'consolidado': consolidado})

    except ValueError as e:
        return jsonify({'success': False, 'message': str(e)}), 400
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Erro ao consolidar cálculos: {str(e)}'}), 500


@sumov_bp.route('/deliberacao-pagamento/nova', methods=['GET', 'POST'])
@login_required
def deliberacao_pagamento_nova():
    """Criar nova Deliberação de Pagamento (permite somar mais de um cálculo do mesmo índice)"""
    if request.method == 'POST':
        try:
            from app.models.deliberacao_pagamento import DeliberacaoPagamentoCalculo

            # ===== CAPTURA DADOS DO FORMULÁRIO =====
            contrato = request.form.get('contrato', '').strip()
            matricula = request.form.get('matricula', '').strip() or None
            dt_arrematacao_str = request.form.get('dt_arrematacao', '').strip()
            dt_registro_str = request.form.get('dt_registro', '').strip()

            # Cálculos do SISCalculo marcados (um ou mais, do mesmo índice)
            chaves_calculos = [c.strip() for c in request.form.getlist('calculos_selecionados') if c.strip()]

            # Campos manuais de valor
            vr_divida_condominio_manual_str = request.form.get('vr_divida_condominio_manual', '').strip()
            vr_demais_encargos_str = request.form.get('vr_divida_condominio_2', '').strip()
            indice_usado_condominio = request.form.get('indice_usado_condominio', '').strip() or None

            dt_periodo_inicio_str = request.form.get('dt_periodo_cobranca_inicio', '').strip()
            dt_periodo_fim_str = request.form.get('dt_periodo_cobranca_fim', '').strip()

            # Campos da parte final
            gravame_matricula = request.form.get('gravame_matricula', '').strip() or None
            acoes_negociais_adm = request.form.get('acoes_negociais_administrativas', '').strip() or None
            nr_processos = request.form.get('nr_processos_judiciais', '').strip() or None
            vara_processo = request.form.get('vara_processo', '').strip() or None
            fase_processo = request.form.get('fase_processo', '').strip() or None
            relatorio_assessoria = request.form.get('relatorio_assessoria_juridica', '').strip() or None
            penalidade_ans = request.form.get('penalidade_ans_caixa', '').strip() or None
            prejuizo_financeiro = request.form.get('prejuizo_financeiro_caixa', '').strip() or None
            consideracoes_analista = request.form.get('consideracoes_analista', '').strip() or None
            consideracoes_gestor = request.form.get('consideracoes_gestor', '').strip() or None
            consideracoes_gestor_sumov = request.form.get('consideracoes_gestor_sumov', '').strip() or None
            tipo_pagamento_venda = request.form.get('tipo_pagamento_venda', '').strip() or None

            # ===== IPTU =====
            situacao_iptu = request.form.get('situacao_iptu', '').strip() or None
            vr_iptu_str = request.form.get('vr_iptu', '').strip()

            # ===== VALIDAÇÕES OBRIGATÓRIAS =====
            if not contrato:
                flash('Por favor, informe o Contrato/Imóvel.', 'danger')
                return redirect(url_for('sumov.deliberacao_pagamento_nova'))

            if not chaves_calculos:
                flash('Por favor, selecione pelo menos um cálculo do SISCalculo.', 'danger')
                return redirect(url_for('sumov.deliberacao_pagamento_nova'))

            if indice_usado_condominio and len(indice_usado_condominio) > 5:
                indice_usado_condominio = indice_usado_condominio[:5]

            # ===== CONVERSÃO DE DATAS =====
            def _ler_data(valor_str, nome):
                if not valor_str:
                    return None
                try:
                    return datetime.strptime(valor_str, '%Y-%m-%d').date()
                except ValueError:
                    raise ValueError(f'{nome} inválida.')

            try:
                dt_arrematacao = _ler_data(dt_arrematacao_str, 'Data de Arrematação')
                dt_registro = _ler_data(dt_registro_str, 'Data do Registro')
                dt_periodo_cobranca_inicio = _ler_data(dt_periodo_inicio_str, 'Data de início do período de cobrança')
                dt_periodo_cobranca_fim = _ler_data(dt_periodo_fim_str, 'Data de fim do período de cobrança')

                # ===== CONVERSÃO DE VALORES =====
                vr_divida_condominio_manual = _dlp_valor_br(vr_divida_condominio_manual_str,
                                                            'Valor da Dívida do Condomínio (Manual)')
                vr_demais_encargos = _dlp_valor_br(vr_demais_encargos_str, 'Demais Encargos (Manual)')

                vr_iptu = None
                if situacao_iptu == 'Em aberto':
                    vr_iptu = _dlp_valor_br(vr_iptu_str, 'Valor do IPTU')

                # ===== CÁLCULOS DO SISCALCULO (recalculados no backend) =====
                consolidado = _dlp_consolidar_calculos(contrato, chaves_calculos)
            except ValueError as e:
                flash(str(e), 'danger')
                return redirect(url_for('sumov.deliberacao_pagamento_nova'))

            vr_divida_inicial = _dlp_arredondar(consolidado['valor_cotas'])
            vr_debito_excluido_prescritas = _dlp_arredondar(consolidado['valor_prescrito'])
            vr_debito_calculado_emgea = _dlp_arredondar(consolidado['valor_com_honorarios'])
            vr_honorarios = _dlp_arredondar(consolidado['valor_honorarios'])
            perc_honorarios_emgea = (_dlp_arredondar(consolidado['perc_honorarios_unico'])
                                     if consolidado['perc_honorarios_unico'] is not None else None)
            indice_debito_emgea = consolidado['nome_indice']
            periodo_prescrito = consolidado['periodo_prescricao']

            # Se o usuário não informou o período, usa o detectado nos cálculos
            if not dt_periodo_cobranca_inicio and consolidado['dt_periodo_cobranca_inicio']:
                dt_periodo_cobranca_inicio = _dlp_para_data(consolidado['dt_periodo_cobranca_inicio'])
            if not dt_periodo_cobranca_fim and consolidado['dt_periodo_cobranca_fim']:
                dt_periodo_cobranca_fim = _dlp_para_data(consolidado['dt_periodo_cobranca_fim'])

            # ===== BUSCA: Data de Entrada no Estoque =====
            sql_estoque = text("""
                SELECT TOP 1 [DT_ENTRADA_ESTOQUE]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB012_IMOVEIS_NAO_USO_ESTOQUE]
                WHERE [NR_CONTRATO] = :contrato
            """)
            result_estoque = db.session.execute(sql_estoque, {'contrato': contrato}).fetchone()
            dt_entrada_estoque = result_estoque[0] if result_estoque else None

            # ===== BUSCA: Valor de Avaliação e Data do Laudo =====
            sql_avaliacao = text("""
                SELECT TOP 1 [VR_LAUDO_AVALIACAO], [DT_LAUDO]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB001_IMOVEIS_NAO_USO_STATUS]
                WHERE [NR_CONTRATO] = :contrato
                ORDER BY [DT_REFERENCIA] DESC
            """)
            result_avaliacao = db.session.execute(sql_avaliacao, {'contrato': contrato}).fetchone()
            vr_avaliacao = result_avaliacao[0] if result_avaliacao and result_avaliacao[0] else None
            dt_laudo = result_avaliacao[1] if result_avaliacao and result_avaliacao[1] else None

            # ===== BUSCA: Status do Imóvel =====
            sql_status = text("""
                SELECT TOP 1 [DSC_SITUACAO]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB020_IMOVEIS_RM_TOTVS]
                WHERE [IMOVEL] = :contrato
            """)
            result_status = db.session.execute(sql_status, {'contrato': contrato}).fetchone()
            status_imovel = result_status[0] if result_status else None

            # ===== BUSCA: Dados de Venda =====
            sql_venda = text("""
                SELECT TOP 1 [VR_VENDA], [DT_VENDA], [NO_COMPRADOR]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB023_VENDA_IMOVEIS_RM_TOTVS]
                WHERE [NU_IMOVEL] = :contrato
                ORDER BY [DT_VENDA] DESC
            """)
            result_venda = db.session.execute(sql_venda, {'contrato': contrato}).fetchone()
            vr_venda = result_venda[0] if result_venda and result_venda[0] else None
            dt_venda = result_venda[1] if result_venda and result_venda[1] else None
            nome_comprador = result_venda[2] if result_venda and result_venda[2] else None

            # ===== BUSCA: Débitos Pagos (SISDEX + SISGEA + SISINC) =====
            sql_sisdex = text("""
                SELECT SUM([VR_PAGO])
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB017_DESPESAS_MANUTENCAO]
                WHERE [NU_CONTRATO] = :contrato
            """)
            result_sisdex = db.session.execute(sql_sisdex, {'contrato': contrato}).fetchone()
            vr_debitos_sisdex = result_sisdex[0] if result_sisdex and result_sisdex[0] else Decimal('0')

            sql_sisgea = text("""
                SELECT SUM([VR_DESPESA])
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB004_DESPESAS_ANALITICO]
                WHERE [NR_CONTRATO] = :contrato
            """)
            result_sisgea = db.session.execute(sql_sisgea, {'contrato': contrato}).fetchone()
            vr_debitos_sisgea = result_sisgea[0] if result_sisgea and result_sisgea[0] else Decimal('0')

            sql_sisinc = text("""
                SELECT SUM([VR_LANCAMENTO])
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB014_DESPESAS_EXECUCAO_SISINC]
                WHERE [NU_CONTRATO] = :contrato
            """)
            result_sisinc = db.session.execute(sql_sisinc, {'contrato': contrato}).fetchone()
            vr_debitos_sisinc = result_sisinc[0] if result_sisinc and result_sisinc[0] else Decimal('0')

            vr_debitos_total = (_dlp_decimal(vr_debitos_sisdex) + _dlp_decimal(vr_debitos_sisgea)
                                + _dlp_decimal(vr_debitos_sisinc))

            # ===== STATUS E GESTORES QUE DELIBERARAM =====
            status_documento = 'RASCUNHO'
            usuario_deliberou = None
            usuario_gestor_geadi = None
            usuario_gestor_sumov = None
            dt_deliberacao_geadi = None
            dt_deliberacao_sumov = None

            if consideracoes_gestor:
                status_documento = 'DELIBERADO'
                usuario_gestor_geadi = current_user.nome
                dt_deliberacao_geadi = datetime.utcnow()
                if not usuario_deliberou:
                    usuario_deliberou = current_user.nome

            if consideracoes_gestor_sumov:
                status_documento = 'DELIBERADO'
                usuario_gestor_sumov = current_user.nome
                dt_deliberacao_sumov = datetime.utcnow()
                if not usuario_deliberou:
                    usuario_deliberou = current_user.nome

            # ===== VERIFICAR SE JÁ EXISTE REGISTRO =====
            deliberacao_existente = DeliberacaoPagamento.buscar_por_contrato(contrato)

            if deliberacao_existente:
                deliberacao = deliberacao_existente
                acao_log = 'atualizar'
                mensagem = 'Deliberação de Pagamento atualizada com sucesso!'
            else:
                deliberacao = DeliberacaoPagamento(
                    NU_CONTRATO=contrato,
                    USUARIO_CRIACAO=current_user.nome,
                    CREATED_AT=datetime.utcnow()
                )
                acao_log = 'criar'
                mensagem = 'Deliberação de Pagamento criada com sucesso!'

            # ===== PREENCHER CAMPOS (mesmo bloco para criar e atualizar) =====
            deliberacao.COLABORADOR_ANALISOU = current_user.nome
            deliberacao.DT_ANALISE = datetime.now().date()
            deliberacao.MATRICULA_CAIXA_EMGEA = matricula
            deliberacao.DT_ARREMATACAO_AQUISICAO = dt_arrematacao
            deliberacao.DT_ENTRADA_ESTOQUE = dt_entrada_estoque
            deliberacao.PERIODO_PRESCRITO = periodo_prescrito
            deliberacao.DT_PERIODO_COBRANCA_INICIO = dt_periodo_cobranca_inicio
            deliberacao.DT_PERIODO_COBRANCA_FIM = dt_periodo_cobranca_fim
            deliberacao.VR_DIVIDA_CONDOMINIO_1 = vr_divida_inicial            # soma das cotas dos cálculos
            deliberacao.VR_COBRADO_CONDOMINIO = vr_divida_condominio_manual   # Valor da Dívida do Condomínio (Manual)
            deliberacao.VR_DIVIDA_CONDOMINIO_2 = vr_demais_encargos           # Demais Encargos (Manual)
            deliberacao.INDICE_USADO_CONDOMINIO = indice_usado_condominio
            deliberacao.VR_DEBITO_EXCLUIDO_PRESCRITAS = vr_debito_excluido_prescritas
            deliberacao.VR_DEBITO_CALCULADO_EMGEA = vr_debito_calculado_emgea  # soma (com honorários)
            deliberacao.INDICE_DEBITO_EMGEA = indice_debito_emgea
            deliberacao.PERC_HONORARIOS_EMGEA = perc_honorarios_emgea           # None se percentuais diferentes
            deliberacao.VR_HONORARIOS_EMGEA = vr_honorarios                     # soma dos honorários
            deliberacao.DT_CALCULO_EMGEA = datetime.now().date()
            deliberacao.VR_AVALIACAO = vr_avaliacao
            deliberacao.DT_LAUDO = dt_laudo
            deliberacao.STATUS_IMOVEL = status_imovel
            deliberacao.VR_VENDA = vr_venda
            deliberacao.DT_VENDA = dt_venda
            deliberacao.NOME_COMPRADOR = nome_comprador
            deliberacao.DT_REGISTRO = dt_registro
            deliberacao.VR_DEBITOS_SISDEX = vr_debitos_sisdex
            deliberacao.VR_DEBITOS_SISGEA = vr_debitos_sisgea
            deliberacao.VR_DEBITOS_SISINC = vr_debitos_sisinc
            deliberacao.VR_DEBITOS_TOTAL = vr_debitos_total
            deliberacao.GRAVAME_MATRICULA = gravame_matricula
            deliberacao.ACOES_NEGOCIAIS_ADMINISTRATIVAS = acoes_negociais_adm
            deliberacao.NR_PROCESSOS_JUDICIAIS = nr_processos
            deliberacao.VARA_PROCESSO = vara_processo
            deliberacao.FASE_PROCESSO = fase_processo
            deliberacao.RELATORIO_ASSESSORIA_JURIDICA = relatorio_assessoria
            deliberacao.PENALIDADE_ANS_CAIXA = penalidade_ans
            deliberacao.PREJUIZO_FINANCEIRO_CAIXA = prejuizo_financeiro
            deliberacao.CONSIDERACOES_ANALISTA_GEADI = consideracoes_analista
            deliberacao.CONSIDERACOES_GESTOR_GEADI = consideracoes_gestor
            deliberacao.CONSIDERACOES_GESTOR_SUMOV = consideracoes_gestor_sumov
            deliberacao.TIPO_PAGAMENTO_VENDA = tipo_pagamento_venda
            deliberacao.SITUACAO_IPTU = situacao_iptu
            deliberacao.VR_IPTU = vr_iptu
            deliberacao.STATUS_DOCUMENTO = status_documento

            if status_documento == 'DELIBERADO' and not deliberacao.USUARIO_DELIBEROU:
                deliberacao.USUARIO_DELIBEROU = usuario_deliberou
            if consideracoes_gestor:
                deliberacao.USUARIO_GESTOR_GEADI = usuario_gestor_geadi
                deliberacao.DT_DELIBERACAO_GEADI = dt_deliberacao_geadi
            if consideracoes_gestor_sumov:
                deliberacao.USUARIO_GESTOR_SUMOV = usuario_gestor_sumov
                deliberacao.DT_DELIBERACAO_SUMOV = dt_deliberacao_sumov

            if deliberacao_existente:
                deliberacao.USUARIO_ATUALIZACAO = current_user.nome
                deliberacao.UPDATED_AT = datetime.utcnow()

            # ===== CÁLCULOS ESCOLHIDOS (MOV_TB062) - troca os antigos pelos novos =====
            DeliberacaoPagamentoCalculo.excluir_por_contrato(contrato)
            for calc in consolidado['calculos']:
                db.session.add(DeliberacaoPagamentoCalculo(
                    NU_CONTRATO=contrato,
                    DT_ATUALIZACAO_SISCALCULO=_dlp_para_data(calc['dt_atualizacao']),
                    ID_INDICE_ECONOMICO=calc['id_indice'],
                    DSC_INDICE_ECONOMICO=calc['nome_indice'],
                    QTD_PARCELAS=calc['qtd_parcelas'],
                    VR_DIVIDA_SISCALCULO=_dlp_arredondar(calc['valor_cotas']),
                    VR_DIVIDA_SEM_HONORARIOS=_dlp_arredondar(calc['valor_divida']),
                    PERC_HONORARIOS=_dlp_arredondar(calc['perc_honorarios']),
                    VR_HONORARIOS=_dlp_arredondar(calc['valor_honorarios']),
                    VR_TOTAL_COM_HONORARIOS=_dlp_arredondar(calc['valor_com_honorarios']),
                    VR_PRESCRITO=_dlp_arredondar(calc['valor_prescrito']),
                    DT_VENCIMENTO_INICIO=_dlp_para_data(calc['dt_vencimento_inicio']),
                    DT_VENCIMENTO_FIM=_dlp_para_data(calc['dt_vencimento_fim']),
                    USUARIO_CRIACAO=current_user.nome,
                    CREATED_AT=datetime.utcnow()
                ))

            # ===== SALVAR NO BANCO (deliberação + cálculos no mesmo commit) =====
            if deliberacao.salvar():
                datas_calc = ', '.join(c['dt_atualizacao_br'] for c in consolidado['calculos'])
                registrar_log(
                    acao=acao_log,
                    entidade='deliberacao_pagamento',
                    entidade_id=contrato,
                    descricao=(f'Deliberação de Pagamento para contrato {contrato}: {indice_debito_emgea} '
                               f'({consolidado["qtd_calculos"]} cálculo(s): {datas_calc})')
                )
                flash(mensagem, 'success')
                return redirect(url_for('sumov.deliberacao_pagamento'))

            flash('Erro ao salvar deliberação no banco de dados.', 'danger')
            return redirect(url_for('sumov.deliberacao_pagamento_nova'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao processar deliberação: {str(e)}', 'danger')
            import traceback
            traceback.print_exc()
            return redirect(url_for('sumov.deliberacao_pagamento_nova'))

    # GET - Carregar página do formulário
    return render_template('sumov/deliberacao_pagamento/nova.html')


@sumov_bp.route('/deliberacao-pagamento/buscar-dados-contrato', methods=['POST'])
@login_required
def buscar_dados_contrato():
    """Busca dados do contrato nas tabelas do banco (lista TODOS os cálculos do SISCalculo)"""
    try:
        data = request.get_json() or {}
        contrato = (data.get('contrato') or '').strip()

        if not contrato:
            return jsonify({'success': False, 'message': 'Contrato não informado'})

        # ===== BUSCA 1: Data de Entrada no Estoque =====
        sql_estoque = text("""
            SELECT TOP 1 [DT_ENTRADA_ESTOQUE]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB012_IMOVEIS_NAO_USO_ESTOQUE]
            WHERE [NR_CONTRATO] = :contrato
        """)
        result_estoque = db.session.execute(sql_estoque, {'contrato': contrato}).fetchone()
        dt_entrada_estoque = result_estoque[0].strftime('%Y-%m-%d') if result_estoque and result_estoque[0] else None

        # ===== BUSCA 2: Cálculos disponíveis no SISCalculo (todas as DT_ATUALIZACAO) =====
        calculos_disponiveis = _dlp_listar_calculos_siscalculo(contrato)

        # ===== BUSCA 3: Valor de Avaliação e Data do Laudo =====
        sql_avaliacao = text("""
            SELECT TOP 1 [VR_LAUDO_AVALIACAO], [DT_LAUDO]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB001_IMOVEIS_NAO_USO_STATUS]
            WHERE [NR_CONTRATO] = :contrato
            ORDER BY [DT_REFERENCIA] DESC
        """)
        result_avaliacao = db.session.execute(sql_avaliacao, {'contrato': contrato}).fetchone()
        vr_avaliacao = float(result_avaliacao[0]) if result_avaliacao and result_avaliacao[0] else None
        dt_laudo = result_avaliacao[1].strftime('%Y-%m-%d') if result_avaliacao and result_avaliacao[1] else None

        # ===== BUSCA 4: Status do Imóvel =====
        sql_status = text("""
            SELECT TOP 1 [DSC_SITUACAO]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB020_IMOVEIS_RM_TOTVS]
            WHERE [IMOVEL] = :contrato
        """)
        result_status = db.session.execute(sql_status, {'contrato': contrato}).fetchone()
        status_imovel = result_status[0] if result_status else None

        # ===== BUSCA 5: Dados de Venda + TIPO DE PAGAMENTO =====
        sql_venda = text("""
            SELECT TOP 1 [VR_VENDA], [DT_VENDA], [NO_COMPRADOR], [VR_SD_DEVEDOR]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB023_VENDA_IMOVEIS_RM_TOTVS]
            WHERE [NU_IMOVEL] = :contrato
            ORDER BY [DT_VENDA] DESC
        """)
        result_venda = db.session.execute(sql_venda, {'contrato': contrato}).fetchone()
        vr_venda = float(result_venda[0]) if result_venda and result_venda[0] else None
        dt_venda = result_venda[1].strftime('%Y-%m-%d') if result_venda and result_venda[1] else None
        nome_comprador = result_venda[2] if result_venda and result_venda[2] else None

        tipo_pagamento_venda = None
        if result_venda and result_venda[3] is not None:
            tipo_pagamento_venda = 'PARCELADO' if float(result_venda[3]) > 0 else 'A_VISTA'

        # ===== BUSCA 6: Processos Judiciais =====
        sql_processos = text("""
            SELECT [nrProcessoCnj]
            FROM [BDEMGEAODS].[SISJUD].[tblProcessoCredito]
            WHERE [nrContrato] = :contrato
        """)
        result_processos = db.session.execute(sql_processos, {'contrato': contrato}).fetchall()

        if not result_processos:
            try:
                sql_processos_alt = text("""
                    SELECT [nrProcessoCnj]
                    FROM [BDEMGEAODS].[SISJUD].[tblProcessoCredito]
                    WHERE CAST([fkContratoSISCTR] AS VARCHAR(50)) = :contrato
                """)
                result_processos = db.session.execute(sql_processos_alt, {'contrato': contrato}).fetchall()
            except Exception:
                result_processos = []

        processos_judiciais = []
        sql_detalhes = text("""
            SELECT [dsComarca], [dsLocal], [dsFaseProcessual]
            FROM [BDEMGEAODS].[SISJUD].[tblProcessoEmgea]
            WHERE [nrProcessoCnj] = :nr_processo
        """)
        for processo in result_processos or []:
            nr_processo = processo[0]
            result_detalhes = db.session.execute(sql_detalhes, {'nr_processo': nr_processo}).fetchone()
            if result_detalhes:
                comarca = result_detalhes[0] or ''
                local = result_detalhes[1] or ''
                fase = result_detalhes[2] or ''
                vara = f"{comarca}-{local}" if comarca and local else comarca or local or 'Não informado'
                processos_judiciais.append({'numero': nr_processo, 'vara': vara, 'fase': fase})

        # ===== BUSCA 7: Débitos Pagos - SISDEX / SISGEA / SISINC =====
        sql_sisdex = text("""
            SELECT SUM([VR_PAGO])
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB017_DESPESAS_MANUTENCAO]
            WHERE [NU_CONTRATO] = :contrato
        """)
        result_sisdex = db.session.execute(sql_sisdex, {'contrato': contrato}).fetchone()
        vr_sisdex = float(result_sisdex[0]) if result_sisdex and result_sisdex[0] else 0

        sql_sisgea = text("""
            SELECT SUM([VR_DESPESA])
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB004_DESPESAS_ANALITICO]
            WHERE [NR_CONTRATO] = :contrato
        """)
        result_sisgea = db.session.execute(sql_sisgea, {'contrato': contrato}).fetchone()
        vr_sisgea = float(result_sisgea[0]) if result_sisgea and result_sisgea[0] else 0

        sql_sisinc = text("""
            SELECT SUM([VR_LANCAMENTO])
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB014_DESPESAS_EXECUCAO_SISINC]
            WHERE [NU_CONTRATO] = :contrato
        """)
        result_sisinc = db.session.execute(sql_sisinc, {'contrato': contrato}).fetchone()
        vr_sisinc = float(result_sisinc[0]) if result_sisinc and result_sisinc[0] else 0

        vr_total_debitos = vr_sisdex + vr_sisgea + vr_sisinc

        # Índices que possuem mais de um cálculo (para avisar que é possível somar)
        indices_com_varios = sorted(set(
            c['nome_indice'] for c in calculos_disponiveis if c['qtd_calculos_mesmo_indice'] > 1
        ))

        # ===== RETORNAR TODOS OS DADOS =====
        # Obs.: período prescrito, período de cobrança, valor inicial e prescritas agora
        # vêm da rota /consolidar-calculos, conforme os cálculos marcados.
        return jsonify({
            'success': True,
            'dt_entrada_estoque': dt_entrada_estoque,
            'calculos_disponiveis': calculos_disponiveis,
            'indices_com_varios_calculos': indices_com_varios,
            'vr_avaliacao': vr_avaliacao,
            'dt_laudo': dt_laudo,
            'status_imovel': status_imovel,
            'vr_venda': vr_venda,
            'dt_venda': dt_venda,
            'nome_comprador': nome_comprador,
            'tipo_pagamento_venda': tipo_pagamento_venda,
            'processos_judiciais': processos_judiciais,
            'vr_debitos_sisdex': vr_sisdex,
            'vr_debitos_sisgea': vr_sisgea,
            'vr_debitos_sisinc': vr_sisinc,
            'vr_debitos_total': vr_total_debitos
        })

    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Erro ao buscar dados: {str(e)}'}), 500


@sumov_bp.route('/deliberacao-pagamento/editar/<contrato>', methods=['GET', 'POST'])
@login_required
def deliberacao_pagamento_editar(contrato):
    """Editar uma Deliberação de Pagamento existente (cálculos do SISCalculo ficam somente leitura)"""
    try:
        deliberacao = DeliberacaoPagamento.buscar_por_contrato(contrato)

        if not deliberacao:
            flash('Deliberação não encontrada.', 'warning')
            return redirect(url_for('sumov.deliberacao_pagamento'))

        # ===== POST - SALVAR EDIÇÕES =====
        if request.method == 'POST':
            try:
                matricula = request.form.get('matricula', '').strip() or None
                dt_arrematacao_str = request.form.get('dt_arrematacao', '').strip()
                dt_registro_str = request.form.get('dt_registro', '').strip()
                vr_divida_condominio_manual_str = request.form.get('vr_divida_condominio_manual', '').strip()
                vr_demais_encargos_str = request.form.get('vr_divida_condominio_2', '').strip()
                indice_usado_condominio = request.form.get('indice_usado_condominio', '').strip() or None

                consideracoes_analista = request.form.get('consideracoes_analista', '').strip() or None
                consideracoes_gestor_geadi = request.form.get('consideracoes_gestor', '').strip() or None
                consideracoes_gestor_sumov = request.form.get('consideracoes_gestor_sumov', '').strip() or None
                gravame_matricula = request.form.get('gravame_matricula', '').strip() or None
                acoes_negociais_adm = request.form.get('acoes_negociais_administrativas', '').strip() or None
                nr_processos = request.form.get('nr_processos_judiciais', '').strip() or None
                vara_processo = request.form.get('vara_processo', '').strip() or None
                fase_processo = request.form.get('fase_processo', '').strip() or None
                relatorio_assessoria = request.form.get('relatorio_assessoria_juridica', '').strip() or None
                penalidade_ans = request.form.get('penalidade_ans_caixa', '').strip() or None
                prejuizo_financeiro = request.form.get('prejuizo_financeiro_caixa', '').strip() or None

                situacao_iptu = request.form.get('situacao_iptu', '').strip() or None
                vr_iptu_str = request.form.get('vr_iptu', '').strip()

                if indice_usado_condominio and len(indice_usado_condominio) > 5:
                    indice_usado_condominio = indice_usado_condominio[:5]

                try:
                    dt_arrematacao = None
                    if dt_arrematacao_str:
                        try:
                            dt_arrematacao = datetime.strptime(dt_arrematacao_str, '%Y-%m-%d').date()
                        except ValueError:
                            raise ValueError('Data de Arrematação inválida.')

                    dt_registro = None
                    if dt_registro_str:
                        try:
                            dt_registro = datetime.strptime(dt_registro_str, '%Y-%m-%d').date()
                        except ValueError:
                            raise ValueError('Data do Registro inválida.')

                    vr_divida_condominio_manual = _dlp_valor_br(vr_divida_condominio_manual_str,
                                                                'Valor da Dívida do Condomínio (Manual)')
                    vr_demais_encargos = _dlp_valor_br(vr_demais_encargos_str, 'Demais Encargos (Manual)')

                    vr_iptu = None
                    if situacao_iptu == 'Em aberto':
                        vr_iptu = _dlp_valor_br(vr_iptu_str, 'Valor do IPTU')
                except ValueError as e:
                    flash(str(e), 'danger')
                    return redirect(url_for('sumov.deliberacao_pagamento_editar', contrato=contrato))

                # Gestor GEADI preencheu/mudou considerações
                if consideracoes_gestor_geadi and consideracoes_gestor_geadi != deliberacao.CONSIDERACOES_GESTOR_GEADI:
                    deliberacao.USUARIO_GESTOR_GEADI = current_user.nome
                    deliberacao.DT_DELIBERACAO_GEADI = datetime.utcnow()

                # Gestor SUMOV preencheu/mudou considerações
                if consideracoes_gestor_sumov and consideracoes_gestor_sumov != deliberacao.CONSIDERACOES_GESTOR_SUMOV:
                    deliberacao.USUARIO_GESTOR_SUMOV = current_user.nome
                    deliberacao.DT_DELIBERACAO_SUMOV = datetime.utcnow()

                deliberacao.MATRICULA_CAIXA_EMGEA = matricula
                deliberacao.DT_ARREMATACAO_AQUISICAO = dt_arrematacao
                deliberacao.DT_REGISTRO = dt_registro
                deliberacao.VR_COBRADO_CONDOMINIO = vr_divida_condominio_manual
                deliberacao.VR_DIVIDA_CONDOMINIO_2 = vr_demais_encargos
                deliberacao.INDICE_USADO_CONDOMINIO = indice_usado_condominio

                deliberacao.CONSIDERACOES_ANALISTA_GEADI = consideracoes_analista
                deliberacao.CONSIDERACOES_GESTOR_GEADI = consideracoes_gestor_geadi
                deliberacao.CONSIDERACOES_GESTOR_SUMOV = consideracoes_gestor_sumov
                deliberacao.GRAVAME_MATRICULA = gravame_matricula
                deliberacao.ACOES_NEGOCIAIS_ADMINISTRATIVAS = acoes_negociais_adm
                deliberacao.NR_PROCESSOS_JUDICIAIS = nr_processos
                deliberacao.VARA_PROCESSO = vara_processo
                deliberacao.FASE_PROCESSO = fase_processo
                deliberacao.RELATORIO_ASSESSORIA_JURIDICA = relatorio_assessoria
                deliberacao.PENALIDADE_ANS_CAIXA = penalidade_ans
                deliberacao.PREJUIZO_FINANCEIRO_CAIXA = prejuizo_financeiro
                deliberacao.SITUACAO_IPTU = situacao_iptu
                deliberacao.VR_IPTU = vr_iptu

                if consideracoes_gestor_geadi or consideracoes_gestor_sumov:
                    deliberacao.STATUS_DOCUMENTO = 'DELIBERADO'
                    if not deliberacao.USUARIO_DELIBEROU:
                        deliberacao.USUARIO_DELIBEROU = current_user.nome

                deliberacao.USUARIO_ATUALIZACAO = current_user.nome
                deliberacao.UPDATED_AT = datetime.utcnow()

                if deliberacao.salvar():
                    registrar_log(
                        acao='editar',
                        entidade='deliberacao_pagamento',
                        entidade_id=contrato,
                        descricao=f'Deliberação de Pagamento editada: {contrato}'
                    )
                    flash('Deliberação atualizada com sucesso!', 'success')
                else:
                    flash('Erro ao atualizar deliberação.', 'danger')

                return redirect(url_for('sumov.deliberacao_pagamento'))

            except Exception as e:
                db.session.rollback()
                flash(f'Erro ao atualizar deliberação: {str(e)}', 'danger')
                import traceback
                traceback.print_exc()
                return redirect(url_for('sumov.deliberacao_pagamento'))

        # ===== GET - MOSTRAR FORMULÁRIO DE EDIÇÃO =====
        calculos = _dlp_calculos_gravados_para_tela(deliberacao)
        honorarios_por_percentual = _dlp_honorarios_por_percentual(calculos) if calculos else []

        totais_calculos = {
            'valor_cotas': sum(c['valor_cotas'] for c in calculos),
            'valor_divida': sum(c['valor_divida'] for c in calculos),
            'valor_honorarios': sum(c['valor_honorarios'] for c in calculos),
            'valor_com_honorarios': sum(c['valor_com_honorarios'] for c in calculos),
            'valor_prescrito': sum(c['valor_prescrito'] for c in calculos)
        }

        # Totais por tipo de parcela (somando os cálculos gravados) - mesma regra do PDF
        try:
            totais_por_tipo = _dlp_totais_por_tipo_deliberacao(deliberacao, calculos)
        except Exception as e:
            print(f"Aviso: Não foi possível buscar tipos de parcela: {e}")
            import traceback
            traceback.print_exc()
            totais_por_tipo = []

        return render_template(
            'sumov/deliberacao_pagamento/editar.html',
            deliberacao=deliberacao,
            calculos=calculos,
            totais_calculos=totais_calculos,
            honorarios_por_percentual=honorarios_por_percentual,
            totais_por_tipo=totais_por_tipo
        )

    except Exception as e:
        flash(f'Erro ao carregar deliberação: {str(e)}', 'danger')
        return redirect(url_for('sumov.deliberacao_pagamento'))


@sumov_bp.route('/deliberacao-pagamento/excluir/<contrato>', methods=['POST'])
@login_required
def deliberacao_pagamento_excluir(contrato):
    """Excluir (delete físico) uma Deliberação de Pagamento e os cálculos vinculados"""
    try:
        from app.models.deliberacao_pagamento import DeliberacaoPagamentoCalculo

        deliberacao = DeliberacaoPagamento.buscar_por_contrato(contrato)

        if not deliberacao:
            flash('Deliberação não encontrada.', 'warning')
            return redirect(url_for('sumov.deliberacao_pagamento'))

        registrar_log(
            acao='excluir',
            entidade='deliberacao_pagamento',
            entidade_id=contrato,
            descricao=f'Deliberação de Pagamento excluída (delete físico): {contrato}'
        )

        # Delete físico: primeiro os cálculos vinculados (MOV_TB062), depois a deliberação
        DeliberacaoPagamentoCalculo.excluir_por_contrato(contrato)
        db.session.delete(deliberacao)
        db.session.commit()

        flash('Deliberação excluída com sucesso!', 'success')

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao excluir deliberação: {str(e)}', 'danger')

    return redirect(url_for('sumov.deliberacao_pagamento'))


@sumov_bp.route('/deliberacao-pagamento/pdf/<contrato>')
@login_required
def deliberacao_pagamento_pdf(contrato):
    """Gerar PDF da Deliberação de Pagamento"""
    try:
        from io import BytesIO
        from reportlab.lib.pagesizes import A4
        from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
        from reportlab.lib.units import cm
        from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak, KeepTogether
        from reportlab.lib import colors
        from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_LEFT, TA_RIGHT
        from reportlab.pdfgen import canvas
        from datetime import datetime
        from decimal import Decimal
        import html

        # Buscar deliberação
        deliberacao = DeliberacaoPagamento.buscar_por_contrato(contrato)

        if not deliberacao:
            flash('Deliberação não encontrada.', 'warning')
            return redirect(url_for('sumov.deliberacao_pagamento'))

        # Criar buffer
        buffer = BytesIO()

        # Criar documento
        doc = SimpleDocTemplate(
            buffer,
            pagesize=A4,
            rightMargin=2 * cm,
            leftMargin=2 * cm,
            topMargin=2.5 * cm,
            bottomMargin=2 * cm
        )

        # Estilos
        styles = getSampleStyleSheet()

        style_titulo = ParagraphStyle(
            'CustomTitle',
            parent=styles['Heading1'],
            fontSize=16,
            textColor=colors.HexColor('#1a5490'),
            spaceAfter=20,
            alignment=TA_CENTER,
            fontName='Helvetica-Bold'
        )

        style_subtitulo = ParagraphStyle(
            'CustomSubtitle',
            parent=styles['Heading2'],
            fontSize=12,
            textColor=colors.HexColor('#1a5490'),
            spaceAfter=12,
            spaceBefore=15,
            fontName='Helvetica-Bold'
        )

        style_normal = ParagraphStyle(
            'CustomNormal',
            parent=styles['Normal'],
            fontSize=10,
            alignment=TA_JUSTIFY,
            spaceAfter=8,
            fontName='Helvetica'
        )

        style_label = ParagraphStyle(
            'CustomLabel',
            parent=styles['Normal'],
            fontSize=9,
            textColor=colors.HexColor('#666666'),
            spaceAfter=2,
            fontName='Helvetica-Bold'
        )

        style_valor = ParagraphStyle(
            'CustomValor',
            parent=styles['Normal'],
            fontSize=10,
            spaceAfter=10,
            fontName='Helvetica'
        )

        # Helper functions
        def escape_text(text):
            if not text:
                return '-'
            return html.escape(str(text))

        def formatar_data(data):
            if not data:
                return '-'
            if isinstance(data, str):
                return data
            return data.strftime('%d/%m/%Y')

        def formatar_moeda(valor):
            if not valor:
                return 'R$ 0,00'
            return 'R$ {:,.2f}'.format(float(valor)).replace(',', 'X').replace('.', ',').replace('X', '.')

        def formatar_percentual(valor):
            if not valor:
                return '0,00%'
            return '{:,.2f}%'.format(float(valor)).replace('.', ',')

        # Elementos do PDF
        elements = []

        # ===== CABEÇALHO =====
        elements.append(Paragraph('DELIBERAÇÃO DE PAGAMENTO', style_titulo))
        elements.append(Paragraph(f'Contrato/Imóvel: {escape_text(deliberacao.NU_CONTRATO)}', style_normal))
        elements.append(Spacer(1, 0.5 * cm))

        # ===== SEÇÃO 1: IDENTIFICAÇÃO =====
        elements.append(Paragraph('1. IDENTIFICAÇÃO', style_subtitulo))

        dados_identificacao = [
            ['Colaborador que Analisou:', escape_text(deliberacao.COLABORADOR_ANALISOU)],
            ['Data da Análise:', formatar_data(deliberacao.DT_ANALISE)],
            ['Matrícula (Caixa/Emgea):', escape_text(deliberacao.MATRICULA_CAIXA_EMGEA)],
            ['Data da Arrematação/Aquisição:', formatar_data(deliberacao.DT_ARREMATACAO_AQUISICAO)],
            ['Data de Entrada no Estoque:', formatar_data(deliberacao.DT_ENTRADA_ESTOQUE)]
        ]

        tabela_identificacao = Table(dados_identificacao, colWidths=[7 * cm, 10 * cm])
        tabela_identificacao.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (0, -1), colors.HexColor('#E8F4F8')),
            ('TEXTCOLOR', (0, 0), (0, -1), colors.HexColor('#1a5490')),
            ('ALIGN', (0, 0), (-1, -1), 'LEFT'),
            ('FONTNAME', (0, 0), (0, -1), 'Helvetica-Bold'),
            ('FONTNAME', (1, 0), (1, -1), 'Helvetica'),
            ('FONTSIZE', (0, 0), (-1, -1), 9),
            ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
            ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
            ('LEFTPADDING', (0, 0), (-1, -1), 8),
            ('RIGHTPADDING', (0, 0), (-1, -1), 8),
            ('TOPPADDING', (0, 0), (-1, -1), 6),
            ('BOTTOMPADDING', (0, 0), (-1, -1), 6),
        ]))
        elements.append(tabela_identificacao)
        elements.append(Spacer(1, 0.5 * cm))

        # ===== SEÇÃO 2: COBRANÇA E DÍVIDA =====
        elements.append(Paragraph('2. COBRANÇA E DÍVIDA', style_subtitulo))

        # Cálculos do SISCalculo usados na deliberação (MOV_TB062; deliberação antiga = 1 cálculo)
        calculos_pdf = _dlp_calculos_gravados_para_tela(deliberacao)
        varios_calculos = len(calculos_pdf) > 1

        def rotulo_calculo(calc_item):
            return f"Cálculo {calc_item['numero']} ({formatar_data(calc_item['dt_atualizacao'])})"

        dados_cobranca = [
            ['Período Prescrito:', escape_text(deliberacao.PERIODO_PRESCRITO)],
        ]

        # Período da cobrança: um por cálculo quando houver mais de um; senão o período gravado
        if varios_calculos:
            for calc_pdf in calculos_pdf:
                if calc_pdf['dt_vencimento_inicio'] and calc_pdf['dt_vencimento_fim']:
                    periodo_calc = (f"{formatar_data(calc_pdf['dt_vencimento_inicio'])} até "
                                    f"{formatar_data(calc_pdf['dt_vencimento_fim'])}")
                else:
                    periodo_calc = '-'
                dados_cobranca.append([f"Período da Cobrança\n{rotulo_calculo(calc_pdf)}:", periodo_calc])
        elif deliberacao.DT_PERIODO_COBRANCA_INICIO and deliberacao.DT_PERIODO_COBRANCA_FIM:
            periodo_cobranca_texto = (f"{formatar_data(deliberacao.DT_PERIODO_COBRANCA_INICIO)} até "
                                      f"{formatar_data(deliberacao.DT_PERIODO_COBRANCA_FIM)}")
            dados_cobranca.append(['Período da Cobrança dos Débitos:', periodo_cobranca_texto])

        dados_cobranca.append(['Valor da Dívida (SISCalculo):', formatar_moeda(deliberacao.VR_DIVIDA_CONDOMINIO_1)])

        # Campos manuais (só aparecem se preenchidos)
        if deliberacao.VR_COBRADO_CONDOMINIO:
            dados_cobranca.append(['Valor da Dívida do Condomínio (Manual):',
                                   formatar_moeda(deliberacao.VR_COBRADO_CONDOMINIO)])
        if deliberacao.VR_DIVIDA_CONDOMINIO_2:
            dados_cobranca.append(['Demais Encargos (Manual):', formatar_moeda(deliberacao.VR_DIVIDA_CONDOMINIO_2)])
        if deliberacao.INDICE_USADO_CONDOMINIO:
            dados_cobranca.append(['Índice Usado pelo Condomínio:', escape_text(deliberacao.INDICE_USADO_CONDOMINIO)])

        dados_cobranca.extend([
            ['Valor Excluídos Cotas Prescritas:', formatar_moeda(deliberacao.VR_DEBITO_EXCLUIDO_PRESCRITAS)],
            ['Índice Econômico:', escape_text(deliberacao.INDICE_DEBITO_EMGEA)],
        ])

        # Detalhe de cada cálculo (quebra em duas linhas para não passar da borda)
        if varios_calculos:
            for calc_pdf in calculos_pdf:
                dados_cobranca.append([
                    f"{rotulo_calculo(calc_pdf)}:",
                    f"Dívida {formatar_moeda(calc_pdf['valor_divida'])} + Honorários "
                    f"{formatar_percentual(calc_pdf['perc_honorarios'])} "
                    f"({formatar_moeda(calc_pdf['valor_honorarios'])})\n"
                    f"= {formatar_moeda(calc_pdf['valor_com_honorarios'])}"
                ])

        # Honorários: um por cálculo quando houver mais de um, depois o total
        if varios_calculos:
            for calc_pdf in calculos_pdf:
                dados_cobranca.append([
                    f"Honorários - Cálculo {calc_pdf['numero']}\n"
                    f"({formatar_data(calc_pdf['dt_atualizacao'])} - "
                    f"{formatar_percentual(calc_pdf['perc_honorarios'])}):",
                    formatar_moeda(calc_pdf['valor_honorarios'])
                ])
            dados_cobranca.append(['Valor Total dos Honorários:', formatar_moeda(deliberacao.VR_HONORARIOS_EMGEA)])
        elif calculos_pdf:
            dados_cobranca.extend([
                ['Percentual de Honorários:', formatar_percentual(calculos_pdf[0]['perc_honorarios'])],
                ['Valor dos Honorários:', formatar_moeda(calculos_pdf[0]['valor_honorarios'])],
            ])
        else:
            dados_cobranca.extend([
                ['Percentual de Honorários:', formatar_percentual(deliberacao.PERC_HONORARIOS_EMGEA)],
                ['Valor dos Honorários:', formatar_moeda(deliberacao.VR_HONORARIOS_EMGEA)],
            ])

        # Última linha = total (o estilo da tabela destaca a última linha)
        dados_cobranca.append(['VALOR TOTAL (com Honorários):', formatar_moeda(deliberacao.VR_DEBITO_CALCULADO_EMGEA)])

        tabela_cobranca = Table(dados_cobranca, colWidths=[7 * cm, 10 * cm])
        tabela_cobranca.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (0, -1), colors.HexColor('#E8F4F8')),
            ('TEXTCOLOR', (0, 0), (0, -1), colors.HexColor('#1a5490')),
            ('ALIGN', (0, 0), (-1, -1), 'LEFT'),
            ('FONTNAME', (0, 0), (0, -1), 'Helvetica-Bold'),
            ('FONTNAME', (1, 0), (1, -1), 'Helvetica'),
            ('FONTSIZE', (0, 0), (-1, -1), 9),
            ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
            ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
            ('BACKGROUND', (0, -1), (-1, -1), colors.HexColor('#D4EDDA')),
            ('FONTNAME', (0, -1), (-1, -1), 'Helvetica-Bold'),
            ('FONTSIZE', (0, -1), (-1, -1), 10),
            ('LEFTPADDING', (0, 0), (-1, -1), 8),
            ('RIGHTPADDING', (0, 0), (-1, -1), 8),
            ('TOPPADDING', (0, 0), (-1, -1), 6),
            ('BOTTOMPADDING', (0, 0), (-1, -1), 6),
        ]))
        elements.append(tabela_cobranca)
        elements.append(Spacer(1, 0.5 * cm))

        # Resumo por tipo de parcela: soma de TODOS os cálculos usados na deliberação (MOV_TB062)
        try:
            totais_tipos_pdf = _dlp_totais_por_tipo_deliberacao(deliberacao)

            if totais_tipos_pdf:
                # Criar dados da tabela
                dados_tipos = [['ID', 'Descrição do Tipo', 'Quantidade', 'Valor Total']]

                total_qtd = 0
                total_valor = Decimal('0')

                for t in totais_tipos_pdf:
                    valor = Decimal(str(t['valor_total'])) if t['valor_total'] else Decimal('0')
                    total_qtd += t['quantidade']
                    total_valor += valor

                    dados_tipos.append([
                        str(t['id_tipo']),
                        escape_text(t['descricao']),
                        str(t['quantidade']),
                        formatar_moeda(valor)
                    ])

                # Adicionar linha de totais
                dados_tipos.append([
                    '',
                    'TOTAL GERAL:',
                    str(total_qtd),
                    formatar_moeda(total_valor)
                ])

                # Criar tabela
                tabela_tipos = Table(dados_tipos, colWidths=[2 * cm, 8 * cm, 3 * cm, 4 * cm])
                tabela_tipos.setStyle(TableStyle([
                    # Cabeçalho
                    ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#28a745')),
                    ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
                    ('ALIGN', (0, 0), (-1, 0), 'CENTER'),
                    ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
                    ('FONTSIZE', (0, 0), (-1, 0), 10),

                    # Corpo da tabela
                    ('BACKGROUND', (0, 1), (-1, -2), colors.white),
                    ('TEXTCOLOR', (0, 1), (-1, -2), colors.black),
                    ('ALIGN', (0, 1), (0, -2), 'CENTER'),  # ID centralizado
                    ('ALIGN', (1, 1), (1, -2), 'LEFT'),  # Descrição à esquerda
                    ('ALIGN', (2, 1), (2, -2), 'CENTER'),  # Quantidade centralizada
                    ('ALIGN', (3, 1), (3, -2), 'RIGHT'),  # Valor à direita
                    ('FONTNAME', (0, 1), (-1, -2), 'Helvetica'),
                    ('FONTSIZE', (0, 1), (-1, -2), 9),

                    # Linha de totais (última linha)
                    ('BACKGROUND', (0, -1), (-1, -1), colors.HexColor('#D4EDDA')),
                    ('FONTNAME', (0, -1), (-1, -1), 'Helvetica-Bold'),
                    ('FONTSIZE', (0, -1), (-1, -1), 10),
                    ('ALIGN', (1, -1), (1, -1), 'RIGHT'),
                    ('ALIGN', (2, -1), (2, -1), 'CENTER'),
                    ('ALIGN', (3, -1), (3, -1), 'RIGHT'),

                    # Bordas e padding
                    ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
                    ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
                    ('LEFTPADDING', (0, 0), (-1, -1), 6),
                    ('RIGHTPADDING', (0, 0), (-1, -1), 6),
                    ('TOPPADDING', (0, 0), (-1, -1), 6),
                    ('BOTTOMPADDING', (0, 0), (-1, -1), 6),
                ]))

                # Subtítulo + tabela na mesma página
                elements.append(KeepTogether([
                    Spacer(1, 0.3 * cm),
                    Paragraph('2.1 RESUMO POR TIPO DE PARCELA', style_subtitulo),
                    tabela_tipos
                ]))
                elements.append(Spacer(1, 0.5 * cm))
        except Exception as e:
            # Se der erro ao buscar tipos de parcela, apenas não adiciona no PDF (não quebra)
            print(f"Aviso: Não foi possível adicionar tipos de parcela ao PDF: {e}")

        # ===== SEÇÃO 3: AVALIAÇÃO E VENDA =====
        elements.append(Paragraph('3. AVALIAÇÃO E VENDA', style_subtitulo))

        dados_avaliacao = [
            ['Valor de Avaliação:', formatar_moeda(deliberacao.VR_AVALIACAO)],
            ['Data do Laudo:', formatar_data(deliberacao.DT_LAUDO)],
            ['Status do Imóvel:', escape_text(deliberacao.STATUS_IMOVEL)],
        ]

        if deliberacao.STATUS_IMOVEL and 'VENDIDO' in deliberacao.STATUS_IMOVEL.upper():
            dados_avaliacao.extend([
                ['Valor de Venda:', formatar_moeda(deliberacao.VR_VENDA)],
                ['Data da Venda:', formatar_data(deliberacao.DT_VENDA)],
                ['Nome do Adquirente:', escape_text(deliberacao.NOME_COMPRADOR)],
            ])

            tipo_pagamento_texto = '-'
            if deliberacao.TIPO_PAGAMENTO_VENDA:
                if deliberacao.TIPO_PAGAMENTO_VENDA == 'A_VISTA':
                    tipo_pagamento_texto = 'À Vista'
                elif deliberacao.TIPO_PAGAMENTO_VENDA == 'PARCELADO':
                    tipo_pagamento_texto = 'Parcelado'

            dados_avaliacao.append(['Tipo de Pagamento:', tipo_pagamento_texto])

        dados_avaliacao.append(['Data do Registro:', formatar_data(deliberacao.DT_REGISTRO)])

        tabela_avaliacao = Table(dados_avaliacao, colWidths=[7 * cm, 10 * cm])
        tabela_avaliacao.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (0, -1), colors.HexColor('#E8F4F8')),
            ('TEXTCOLOR', (0, 0), (0, -1), colors.HexColor('#1a5490')),
            ('ALIGN', (0, 0), (-1, -1), 'LEFT'),
            ('FONTNAME', (0, 0), (0, -1), 'Helvetica-Bold'),
            ('FONTNAME', (1, 0), (1, -1), 'Helvetica'),
            ('FONTSIZE', (0, 0), (-1, -1), 9),
            ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
            ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
            ('LEFTPADDING', (0, 0), (-1, -1), 8),
            ('RIGHTPADDING', (0, 0), (-1, -1), 8),
            ('TOPPADDING', (0, 0), (-1, -1), 6),
            ('BOTTOMPADDING', (0, 0), (-1, -1), 6),
        ]))
        elements.append(tabela_avaliacao)
        elements.append(Spacer(1, 0.5 * cm))

        # ===== SEÇÃO 4: AÇÕES E PROCESSOS JUDICIAIS =====
        elements.append(Paragraph('4. AÇÕES E PROCESSOS JUDICIAIS', style_subtitulo))

        if deliberacao.GRAVAME_MATRICULA:
            elements.append(Paragraph('<b>Gravame na Matrícula:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.GRAVAME_MATRICULA), style_valor))

        if deliberacao.ACOES_NEGOCIAIS_ADMINISTRATIVAS:
            elements.append(Paragraph('<b>Ações Negociais Administrativas:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.ACOES_NEGOCIAIS_ADMINISTRATIVAS), style_valor))

        if deliberacao.NR_PROCESSOS_JUDICIAIS:
            elements.append(Paragraph('<b>Nº da Ação Judicial:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.NR_PROCESSOS_JUDICIAIS), style_valor))

        if deliberacao.VARA_PROCESSO:
            elements.append(Paragraph('<b>Vara do Processo:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.VARA_PROCESSO), style_valor))

        if deliberacao.FASE_PROCESSO:
            elements.append(Paragraph('<b>Fase do Processo:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.FASE_PROCESSO), style_valor))

        if deliberacao.RELATORIO_ASSESSORIA_JURIDICA:
            elements.append(Paragraph('<b>Relatório da Assessoria Jurídica:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.RELATORIO_ASSESSORIA_JURIDICA), style_valor))

        elements.append(Spacer(1, 0.3 * cm))

        # ===== SEÇÃO 5: DÉBITOS E PENALIDADES =====
        elements.append(Paragraph('5. DÉBITOS E PENALIDADES', style_subtitulo))

        dados_debitos = [
            ['Débitos Sisdex:', formatar_moeda(deliberacao.VR_DEBITOS_SISDEX)],
            ['Débitos Sisgea:', formatar_moeda(deliberacao.VR_DEBITOS_SISGEA)],
            ['TOTAL de Débitos:', formatar_moeda(deliberacao.VR_DEBITOS_TOTAL)]
        ]

        tabela_debitos = Table(dados_debitos, colWidths=[7 * cm, 10 * cm])
        tabela_debitos.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (0, -1), colors.HexColor('#E8F4F8')),
            ('TEXTCOLOR', (0, 0), (0, -1), colors.HexColor('#1a5490')),
            ('ALIGN', (0, 0), (-1, -1), 'LEFT'),
            ('FONTNAME', (0, 0), (0, -1), 'Helvetica-Bold'),
            ('FONTNAME', (1, 0), (1, -1), 'Helvetica'),
            ('FONTSIZE', (0, 0), (-1, -1), 9),
            ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
            ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
            ('BACKGROUND', (0, -1), (-1, -1), colors.HexColor('#FFF3CD')),
            ('FONTNAME', (0, -1), (-1, -1), 'Helvetica-Bold'),
            ('LEFTPADDING', (0, 0), (-1, -1), 8),
            ('RIGHTPADDING', (0, 0), (-1, -1), 8),
            ('TOPPADDING', (0, 0), (-1, -1), 6),
            ('BOTTOMPADDING', (0, 0), (-1, -1), 6),
        ]))
        elements.append(tabela_debitos)
        elements.append(Spacer(1, 0.3 * cm))

        if deliberacao.PENALIDADE_ANS_CAIXA:
            elements.append(Paragraph('<b>Penalidade de ANS - CAIXA:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.PENALIDADE_ANS_CAIXA), style_valor))

        if deliberacao.PREJUIZO_FINANCEIRO_CAIXA:
            elements.append(Paragraph('<b>Prejuízo Financeiro - CAIXA:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.PREJUIZO_FINANCEIRO_CAIXA), style_valor))

        elements.append(Spacer(1, 0.3 * cm))

        # ===== SEÇÃO 6: CONSIDERAÇÕES FINAIS =====
        elements.append(Paragraph('6. CONSIDERAÇÕES FINAIS', style_subtitulo))

        if deliberacao.CONSIDERACOES_ANALISTA_GEADI:
            elements.append(Paragraph('<b>Considerações da Analista GEADI:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.CONSIDERACOES_ANALISTA_GEADI), style_valor))
            elements.append(Spacer(1, 0.3 * cm))

        if deliberacao.CONSIDERACOES_GESTOR_GEADI:
            elements.append(Paragraph('<b>Considerações Finais do Gestor da GEADI:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.CONSIDERACOES_GESTOR_GEADI), style_valor))
            elements.append(Spacer(1, 0.3 * cm))

        if deliberacao.CONSIDERACOES_GESTOR_SUMOV:
            elements.append(Paragraph('<b>Considerações Finais do Gestor da SUMOV:</b>', style_label))
            elements.append(Paragraph(escape_text(deliberacao.CONSIDERACOES_GESTOR_SUMOV), style_valor))
            elements.append(Spacer(1, 0.3 * cm))

        # ===== RODAPÉ =====
        elements.append(Spacer(1, 1 * cm))
        elements.append(Paragraph(
            f'<i>Documento gerado em {datetime.now().strftime("%d/%m/%Y às %H:%M")}</i>',
            ParagraphStyle('Rodape', parent=styles['Normal'], fontSize=8, textColor=colors.grey, alignment=TA_CENTER)
        ))

        # Construir PDF
        doc.build(elements)

        # Retornar PDF
        buffer.seek(0)
        return send_file(
            buffer,
            mimetype='application/pdf',
            as_attachment=True,
            download_name=f'Deliberacao_Pagamento_{contrato}.pdf'
        )

    except Exception as e:
        import traceback
        traceback.print_exc()
        flash(f'Erro ao gerar PDF: {str(e)}', 'danger')
        return redirect(url_for('sumov.deliberacao_pagamento'))


# ==================== DIFERENÇA DESPESAS X SISCOR ====================

from app.models.diferenca_despesas_siscor import DiferencaDespesasSiscor


@sumov_bp.route('/despesas-pagamentos/diferenca-siscor')
@login_required
def diferenca_despesas_siscor():
    """Página de análise de diferenças entre Despesas e SISCOR"""

    # Buscar datas já formatadas em uma única operação
    datas_formatadas = DiferencaDespesasSiscor.listar_datas_disponiveis_formatadas()

    return render_template('sumov/despesas_pagamentos/diferenca_siscor.html',
                           datas_disponiveis=datas_formatadas)


@sumov_bp.route('/despesas-pagamentos/diferenca-siscor/buscar', methods=['POST'])
@login_required
def buscar_diferenca_siscor():
    """API para buscar diferenças com filtros"""
    try:
        data = request.get_json()

        # Obter filtros do request
        datas_selecionadas = data.get('datas', [])
        id_item = data.get('id_item', None)

        # Converter id_item para int se fornecido
        if id_item:
            try:
                id_item = int(id_item)
            except (ValueError, TypeError):
                id_item = None

        # Buscar registros com filtros
        registros = DiferencaDespesasSiscor.buscar_por_filtros(
            datas=datas_selecionadas if len(datas_selecionadas) > 0 else None,
            id_item=id_item
        )

        # Calcular totais
        totais = DiferencaDespesasSiscor.calcular_totais(registros)

        # Formatar registros para JSON
        registros_formatados = []
        for r in registros:
            registros_formatados.append({
                'dt_despesa': r.DT_DESPESA,
                'dt_despesa_formatada': DiferencaDespesasSiscor.formatar_data_mesano(r.DT_DESPESA),
                'id_item': r.ID_ITEM,
                'vr_siscor': float(r.VR_SISCOR) if r.VR_SISCOR else 0,
                'vr_despesa': float(r.VR_DESPESA) if r.VR_DESPESA else 0,
                'dif': float(r.DIF) if r.DIF else 0
            })

        # Retornar dados
        return jsonify({
            'success': True,
            'registros': registros_formatados,
            'totais': totais,
            'quantidade': len(registros_formatados)
        })

    except Exception as e:
        return jsonify({
            'success': False,
            'erro': str(e)
        }), 500


# =============================================================================
# ROTAS: PENALIDADES ANS
# =============================================================================

@sumov_bp.route('/penalidade-ans')
@login_required
def penalidade_ans_index():
    """
    Página inicial de Penalidades ANS.
    Lista as deliberações salvas, com filtros opcionais por Nº do Contrato
    e por intervalo de Data de Entrada no Estoque (DT_ESTOQUE).
    """
    try:
        from app.models.deliberacao_ans import DeliberacaoANS
        from app.models.penalidade_ans import PenalidadeANS

        # ===== CAPTURAR FILTROS (querystring, método GET) =====
        filtro_contrato = request.args.get('nu_contrato', '').strip()
        filtro_dt_ini = request.args.get('dt_estoque_ini', '').strip()
        filtro_dt_fim = request.args.get('dt_estoque_fim', '').strip()

        # ===== MONTAR A CONSULTA APLICANDO OS FILTROS =====
        query = DeliberacaoANS.query

        # Filtro por Nº do Contrato (busca parcial)
        if filtro_contrato:
            query = query.filter(DeliberacaoANS.NU_CONTRATO.like(f'%{filtro_contrato}%'))

        # Filtro por Data de Entrada no Estoque (intervalo De / Até)
        if filtro_dt_ini:
            try:
                dt_ini = datetime.strptime(filtro_dt_ini, '%Y-%m-%d').date()
                query = query.filter(DeliberacaoANS.DT_ESTOQUE >= dt_ini)
            except ValueError:
                flash('Data inicial do estoque inválida.', 'warning')

        if filtro_dt_fim:
            try:
                dt_fim = datetime.strptime(filtro_dt_fim, '%Y-%m-%d').date()
                query = query.filter(DeliberacaoANS.DT_ESTOQUE <= dt_fim)
            except ValueError:
                flash('Data final do estoque inválida.', 'warning')

        # Ordenação mantida: mais recentes primeiro
        deliberacoes = query.order_by(DeliberacaoANS.CREATED_AT.desc()).all()

        # Contar contratos ANS cadastrados (tabela de referência)
        total_contratos_ans = PenalidadeANS.query.count()

        return render_template('sumov/penalidade_ans/index.html',
                               deliberacoes=deliberacoes,
                               total_contratos_ans=total_contratos_ans,
                               filtro_contrato=filtro_contrato,
                               filtro_dt_ini=filtro_dt_ini,
                               filtro_dt_fim=filtro_dt_fim)

    except Exception as e:
        flash(f'Erro ao carregar penalidades ANS: {str(e)}', 'danger')
        import traceback
        traceback.print_exc()
        return redirect(url_for('sumov.index'))


@sumov_bp.route('/penalidade-ans/nova', methods=['GET', 'POST'])
@login_required
def penalidade_ans_nova():
    """
    Página para cadastrar nova penalidade ANS
    """
    if request.method == 'POST':
        try:
            from app.models.penalidade_ans import PenalidadeANS
            from app.utils.audit import registrar_log
            from decimal import Decimal

            # Capturar dados do formulário
            nu_contrato = request.form.get('nu_contrato', '').strip()
            ini_vigencia_str = request.form.get('ini_vigencia', '').strip()
            fim_vigencia_str = request.form.get('fim_vigencia', '').strip()
            vr_tarifa_str = request.form.get('vr_tarifa', '').strip()
            prazo_dias_str = request.form.get('prazo_dias', '').strip()

            # Validações
            if not nu_contrato or not ini_vigencia_str or not fim_vigencia_str or not vr_tarifa_str:
                flash('Preencha todos os campos obrigatórios (Contrato, Datas de Vigência e Valor da Tarifa).',
                      'warning')
                return redirect(url_for('sumov.penalidade_ans_nova'))

            # Converter datas
            try:
                ini_vigencia = datetime.strptime(ini_vigencia_str, '%Y-%m-%d').date()
                fim_vigencia = datetime.strptime(fim_vigencia_str, '%Y-%m-%d').date()
            except ValueError:
                flash('Datas de vigência inválidas.', 'danger')
                return redirect(url_for('sumov.penalidade_ans_nova'))

            # Validar se data fim é maior que data início
            if fim_vigencia <= ini_vigencia:
                flash('A data de fim da vigência deve ser posterior à data de início.', 'danger')
                return redirect(url_for('sumov.penalidade_ans_nova'))

            try:
                vr_tarifa = Decimal(vr_tarifa_str.replace('.', '').replace(',', '.'))
            except:
                flash('Valor da tarifa inválido.', 'danger')
                return redirect(url_for('sumov.penalidade_ans_nova'))

            prazo_dias = None
            if prazo_dias_str:
                try:
                    prazo_dias = int(prazo_dias_str)
                except ValueError:
                    flash('Prazo em dias inválido.', 'danger')
                    return redirect(url_for('sumov.penalidade_ans_nova'))

            # Verificar se já existe penalidade com mesmas chaves
            existe = PenalidadeANS.query.filter_by(
                NU_CONTRATO=nu_contrato,
                INI_VIGENCIA=ini_vigencia,
                FIM_VIGENCIA=fim_vigencia
            ).first()

            if existe:
                flash('Já existe uma penalidade cadastrada para este contrato com as mesmas datas de vigência.',
                      'warning')
                return redirect(url_for('sumov.penalidade_ans_nova'))

            # Criar nova penalidade (SEM campos de auditoria)
            penalidade = PenalidadeANS(
                NU_CONTRATO=nu_contrato,
                INI_VIGENCIA=ini_vigencia,
                FIM_VIGENCIA=fim_vigencia,
                VR_TARIFA=vr_tarifa,
                PRAZO_DIAS=prazo_dias
            )

            if penalidade.salvar():
                # Registrar log
                registrar_log(
                    acao='criar',
                    entidade='penalidade_ans',
                    entidade_id=f"{nu_contrato}_{ini_vigencia_str}_{fim_vigencia_str}",
                    descricao=f'Cadastro de Penalidade ANS - Contrato {nu_contrato}',
                    dados_novos={
                        'nu_contrato': nu_contrato,
                        'ini_vigencia': ini_vigencia_str,
                        'fim_vigencia': fim_vigencia_str,
                        'vr_tarifa': str(vr_tarifa),
                        'prazo_dias': prazo_dias
                    }
                )

                flash('Penalidade ANS cadastrada com sucesso!', 'success')
                return redirect(url_for('sumov.penalidade_ans_index'))
            else:
                flash('Erro ao salvar penalidade ANS no banco de dados.', 'danger')
                return redirect(url_for('sumov.penalidade_ans_nova'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao processar penalidade ANS: {str(e)}', 'danger')
            import traceback
            traceback.print_exc()
            return redirect(url_for('sumov.penalidade_ans_nova'))

    # GET - Exibir formulário
    return render_template('sumov/penalidade_ans/nova.html')


def verificar_tipo_despesa_contrato(nu_contrato):
    """
    Verifica se o contrato possui despesas de IPTU ou Condomínio
    PEGA O REGISTRO COM A MAIOR DT_LANCAMENTO_PAGAMENTO

    Retorna:
        'IPTU' - se tiver despesas de IPTU (prazo 120 dias)
        'Condomínio' - se tiver apenas despesas de Condomínio (prazo 150 dias)
        'Ambos' - se tiver os dois tipos
        None - se não encontrar despesas
    """
    try:
        print(f"[DEBUG] ===== VERIFICANDO TIPO DE DESPESA DO CONTRATO {nu_contrato} =====")

        # Buscar despesa mais recente (maior DT_LANCAMENTO_PAGAMENTO)
        sql_despesa_recente = text("""
            SELECT TOP 1
                D3.TIPO_DESPESA
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB004_DESPESAS_ANALITICO] D4
            INNER JOIN [BDDASHBOARDBI].[BDG].[MOV_TB003_DESPESAS] D3
                ON D4.DSC_ITEM_SERVICO = D3.DSC_ITEM_SERVICO
            WHERE D4.NR_CONTRATO = :contrato
                AND D3.TIPO_DESPESA IN ('IPTU', 'Condomínio')
                AND D4.DT_LANCAMENTO_PAGAMENTO IS NOT NULL
            ORDER BY D4.DT_LANCAMENTO_PAGAMENTO DESC
        """)

        result = db.session.execute(sql_despesa_recente, {'contrato': nu_contrato}).fetchone()

        if not result:
            print(f"[DEBUG] ⚠️ NENHUMA DESPESA ENCONTRADA! Retornando None (usará 150 dias)")
            return None

        tipo_despesa = result[0]
        print(f"[DEBUG] ✓ Tipo de despesa mais recente: {tipo_despesa}")

        if tipo_despesa == 'IPTU':
            print(f"[DEBUG] ✓ É IPTU - Retornando 'IPTU'")
            return 'IPTU'
        elif tipo_despesa == 'Condomínio':
            print(f"[DEBUG] ✓ É Condomínio - Retornando 'Condomínio'")
            return 'Condomínio'
        else:
            print(f"[DEBUG] ⚠️ Tipo não identificado: {tipo_despesa} - Retornando None")
            return None

    except Exception as e:
        print(f"[ERRO] Erro ao verificar tipo de despesa: {str(e)}")
        import traceback
        traceback.print_exc()
        return None


def obter_prazo_contrato_03_2014(nu_contrato):
    """
    Retorna o prazo correto para o Contrato 03/2014 baseado no tipo de despesa

    Regras:
    - IPTU: 120 dias
    - Condomínio: 150 dias
    - Não encontrado: 150 dias (padrão)
    """
    print(f"\n[DEBUG] ===== OBTENDO PRAZO PARA CONTRATO 03/2014 =====")

    tipo_despesa = verificar_tipo_despesa_contrato(nu_contrato)

    if tipo_despesa == 'IPTU':
        print(f"[INFO] ✓ Contrato {nu_contrato} possui despesas de IPTU → Prazo: 120 dias\n")
        return 120
    else:
        # Condomínio ou não encontrado: usa 150 dias (padrão)
        print(f"[INFO] ⚠️ Contrato {nu_contrato} possui Condomínio ou não encontrado → Prazo: 150 dias (padrão)\n")
        return 150

@sumov_bp.route('/penalidade-ans/consultar', methods=['GET', 'POST'])
@login_required
def penalidade_ans_consultar():
    """
    Página para consultar e calcular penalidades ANS de um imóvel.
    Esta é apenas para VISUALIZAÇÃO dos cálculos.

    OBS.: Os dados de Entrada em Estoque, Venda e Laudo passaram a vir de uma
    ÚNICA view consolidada (MOV_VW012_IMOVEIS_ENTRADA_VENDA_LAUDO_DESPESA),
    chaveada por NU_IMOVEL. O tipo de despesa (IPTU x Condomínio), usado só para
    definir o prazo do Contrato 03/2014, continua sendo obtido pela TB004+TB003.
    """
    if request.method == 'POST':
        try:
            from app.models.penalidade_ans import PenalidadeANS
            from dateutil.relativedelta import relativedelta

            # Capturar número do imóvel
            nu_contrato = request.form.get('nu_contrato', '').strip()

            if not nu_contrato:
                flash('Informe o número do imóvel.', 'warning')
                return redirect(url_for('sumov.penalidade_ans_consultar'))

            # ===== BUSCAR DADOS DO IMÓVEL (VIEW CONSOLIDADA) =====
            # Uma única leitura substitui as antigas consultas às tabelas
            # MOV_TB012 (estoque), MOV_TB023 (venda) e MOV_TB001 (laudo).
            sql_dados = text("""
                SELECT
                    [DT_ENTRADA_ESTOQUE],
                    [DT_VENDA],
                    [VR_VENDA],
                    [DT_LAUDO],
                    [VR_LAUDO_AVAL]
                FROM [BDDASHBOARDBI].[BDG].[MOV_VW012_IMOVEIS_ENTRADA_VENDA_LAUDO_DESPESA]
                WHERE [NU_IMOVEL] = :nu_imovel
            """)
            dados = db.session.execute(sql_dados, {'nu_imovel': nu_contrato}).fetchone()

            # A data de entrada no estoque é obrigatória: sem ela não há cálculo.
            if not dados or not dados[0]:
                flash('Data de entrada no estoque não encontrada para este imóvel.', 'warning')
                return redirect(url_for('sumov.penalidade_ans_consultar'))

            dt_entrada_estoque = dados[0]
            dt_venda = dados[1] if dados[1] else None
            vr_venda = float(dados[2]) if dados[2] is not None else None
            dt_laudo = dados[3] if dados[3] else None
            vr_avaliacao = float(dados[4]) if dados[4] is not None else None

            # ===== BUSCAR TODOS OS CONTRATOS ANS (TABELA DE REFERÊNCIA) =====
            contratos_ans = PenalidadeANS.query.order_by(
                PenalidadeANS.INI_VIGENCIA.asc()
            ).all()

            if not contratos_ans:
                flash('Nenhum contrato ANS cadastrado na tabela de referência.', 'warning')
                return redirect(url_for('sumov.penalidade_ans_consultar'))

            # ===== CALCULAR PENALIDADES PARA CADA CONTRATO ANS =====
            penalidades_calculadas = []
            total_penalidades = 0

            # ===== VERIFICAR TIPO DE DESPESA PARA CONTRATO 03/2014 =====
            # (Mantido: continua consultando MOV_TB004 + MOV_TB003)
            prazo_contrato_03_2014 = obter_prazo_contrato_03_2014(nu_contrato)

            for contrato_ans in contratos_ans:
                # ===== DETERMINAR DATA LIMITE DE PAGAMENTO =====

                if contrato_ans.NU_CONTRATO == 'Contrato s/nº':
                    # Contrato s/nº: entrada estoque + 120 dias
                    data_limite_pagamento = dt_entrada_estoque + timedelta(days=120)

                elif contrato_ans.NU_CONTRATO == 'Contrato 03/2014':
                    # REGRA ESPECIAL: Se entrada < início da vigência, data limite fixa 31/12/2015
                    if dt_entrada_estoque < contrato_ans.INI_VIGENCIA:
                        data_limite_pagamento = datetime(2015, 12, 31).date()
                        print("[INFO] Contrato 03/2014 - Imóvel em estoque antes do contrato: Data limite fixa 31/12/2015")
                    else:
                        # Imóvel entrou DEPOIS do contrato: usa prazo normal (120 IPTU ou 150 Condomínio)
                        data_limite_pagamento = dt_entrada_estoque + timedelta(days=prazo_contrato_03_2014)
                        print(f"[INFO] Contrato 03/2014 - Imóvel em estoque depois do contrato: Prazo {prazo_contrato_03_2014} dias")

                elif contrato_ans.NU_CONTRATO == 'Contrato 13/2019':
                    # Contrato 13/2019: se entrada < início contrato, conta da assinatura
                    if dt_entrada_estoque < contrato_ans.INI_VIGENCIA:
                        data_limite_pagamento = contrato_ans.INI_VIGENCIA + timedelta(days=120)
                        print("[INFO] Contrato 13/2019 - Imóvel em estoque antes do contrato: Prazo conta da assinatura")
                    else:
                        data_limite_pagamento = dt_entrada_estoque + timedelta(days=120)

                else:
                    # Outros contratos: usa prazo da tabela
                    data_limite_pagamento = dt_entrada_estoque + timedelta(days=contrato_ans.PRAZO_DIAS)

                # ===== CALCULAR DATA DE INÍCIO DA PENALIDADE =====

                if contrato_ans.NU_CONTRATO == 'Contrato s/nº':
                    # Contrato s/nº: só pode penalizar após 18 meses da assinatura
                    data_minima_penalizacao = contrato_ans.INI_VIGENCIA + relativedelta(months=18)
                    data_inicio_penalidade = max(data_limite_pagamento, data_minima_penalizacao) + timedelta(days=1)
                    print(f"[DEBUG] Contrato s/nº - Data mínima: {data_minima_penalizacao}, Data limite: {data_limite_pagamento}, Início penalidade: {data_inicio_penalidade}")
                else:
                    # Penalidade começa no dia seguinte ao vencimento do prazo
                    # e não pode começar antes do início da vigência do contrato
                    data_inicio_penalidade = max(data_limite_pagamento + timedelta(days=1), contrato_ans.INI_VIGENCIA)
                    print(f"[DEBUG] {contrato_ans.NU_CONTRATO} - Data limite: {data_limite_pagamento}, Início penalidade: {data_inicio_penalidade}")

                # ===== DATA DE FIM DA PENALIDADE =====
                data_fim_penalidade = contrato_ans.FIM_VIGENCIA

                # ===== VERIFICAR SE HÁ PENALIDADE =====
                if data_inicio_penalidade >= data_fim_penalidade:
                    penalidades_calculadas.append({
                        'nome_contrato': contrato_ans.NU_CONTRATO,
                        'dt_inicio_contrato': contrato_ans.INI_VIGENCIA,
                        'dt_fim_contrato': contrato_ans.FIM_VIGENCIA,
                        'qtd_meses_atraso': 0,
                        'vr_unitario_tarifa': float(contrato_ans.VR_TARIFA),
                        'valor_penalidade': 0
                    })
                    continue

                # ===== CALCULAR QUANTIDADE DE MESES =====
                # Mesma lógica do Access: calcular dias e dividir por 30
                # Fórmula Access: IIf([Atr03]/30>=0.33 And [Atr03]/30<1,1,Int([Atr03]/30))
                dias_atraso = (data_fim_penalidade - data_inicio_penalidade).days
                meses_calculado = dias_atraso / 30.0

                if meses_calculado >= 0.33 and meses_calculado < 1:
                    qtd_meses_atraso = 1
                else:
                    qtd_meses_atraso = int(dias_atraso / 30)

                print(f"[DEBUG] {contrato_ans.NU_CONTRATO} - De {data_inicio_penalidade} até {data_fim_penalidade} = {dias_atraso} dias, {meses_calculado:.2f} meses calculado, {qtd_meses_atraso} meses final")

                # Calcular valor da penalidade
                valor_penalidade = float(contrato_ans.VR_TARIFA) * qtd_meses_atraso

                # Adicionar à lista
                penalidades_calculadas.append({
                    'nome_contrato': contrato_ans.NU_CONTRATO,
                    'dt_inicio_contrato': contrato_ans.INI_VIGENCIA,
                    'dt_fim_contrato': contrato_ans.FIM_VIGENCIA,
                    'qtd_meses_atraso': qtd_meses_atraso,
                    'vr_unitario_tarifa': float(contrato_ans.VR_TARIFA),
                    'valor_penalidade': valor_penalidade
                })

                total_penalidades += valor_penalidade

            # Renderizar página com resultados
            return render_template('sumov/penalidade_ans/consultar.html',
                                   nu_contrato=nu_contrato,
                                   dt_entrada_estoque=dt_entrada_estoque,
                                   vr_venda=vr_venda,
                                   dt_venda=dt_venda,
                                   vr_avaliacao=vr_avaliacao,
                                   dt_laudo=dt_laudo,
                                   penalidades=penalidades_calculadas,
                                   total_penalidades=total_penalidades,
                                   exibir_resultados=True)

        except Exception as e:
            flash(f'Erro ao calcular penalidades: {str(e)}', 'danger')
            import traceback
            traceback.print_exc()
            return redirect(url_for('sumov.penalidade_ans_consultar'))

    # GET - Exibir formulário de pesquisa
    return render_template('sumov/penalidade_ans/consultar.html',
                           exibir_resultados=False)


@sumov_bp.route('/penalidade-ans/visualizar/<nu_contrato>')
@login_required
def penalidade_ans_visualizar(nu_contrato):
    """
    Visualiza todas as penalidades de um contrato específico
    """
    try:
        from app.models.penalidade_ans import PenalidadeANS

        # Buscar penalidades do contrato
        penalidades = PenalidadeANS.query.filter_by(
            NU_CONTRATO=nu_contrato
        ).order_by(
            PenalidadeANS.INI_VIGENCIA.desc()
        ).all()

        if not penalidades:
            flash('Nenhuma penalidade encontrada para este contrato.', 'warning')
            return redirect(url_for('sumov.penalidade_ans_index'))

        return render_template('sumov/penalidade_ans/visualizar.html',
                               nu_contrato=nu_contrato,
                               penalidades=penalidades)

    except Exception as e:
        flash(f'Erro ao carregar penalidades: {str(e)}', 'danger')
        import traceback
        traceback.print_exc()
        return redirect(url_for('sumov.penalidade_ans_index'))


@sumov_bp.route('/penalidade-ans/excluir-deliberacao', methods=['POST'])
@login_required
def penalidade_ans_excluir_deliberacao():
    """
    Exclui uma deliberação ANS salva
    """
    try:
        from app.models.deliberacao_ans import DeliberacaoANS
        from app.utils.audit import registrar_log

        data = request.get_json()
        nu_contrato = data.get('nu_contrato')

        if not nu_contrato:
            return jsonify({'success': False, 'message': 'Contrato não informado'}), 400

        # Buscar deliberação
        deliberacao = DeliberacaoANS.buscar_por_contrato(nu_contrato)

        if not deliberacao:
            return jsonify({'success': False, 'message': 'Deliberação não encontrada'}), 404

        # Excluir
        try:
            db.session.delete(deliberacao)
            db.session.commit()

            # Registrar log
            registrar_log(
                acao='excluir',
                entidade='deliberacao_ans',
                entidade_id=nu_contrato,
                descricao=f'Exclusão de Deliberação ANS - Contrato {nu_contrato}',
                dados_antigos={
                    'nu_contrato': nu_contrato,
                    'vr_ans': str(deliberacao.VR_ANS)
                }
            )

            return jsonify({'success': True, 'message': 'Deliberação excluída com sucesso!'})

        except Exception as e:
            db.session.rollback()
            return jsonify({'success': False, 'message': f'Erro ao excluir: {str(e)}'}), 500

    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/penalidade-ans/salvar-deliberacao', methods=['POST'])
@login_required
def penalidade_ans_salvar_deliberacao():
    """
    Salva a deliberação de penalidades ANS calculadas
    """
    try:
        from app.models.deliberacao_ans import DeliberacaoANS
        from app.utils.audit import registrar_log
        from decimal import Decimal

        data = request.get_json()

        nu_contrato = data.get('nu_contrato', '').strip()
        dt_estoque_str = data.get('dt_estoque', '').strip()
        vr_ans = data.get('vr_ans', 0)

        # Dados dos 3 contratos ANS
        penalidades = data.get('penalidades', [])

        if not nu_contrato or not dt_estoque_str:
            return jsonify({'success': False, 'message': 'Dados incompletos'}), 400

        # Converter data
        dt_estoque = datetime.strptime(dt_estoque_str, '%Y-%m-%d').date()

        # Organizar dados por contrato
        dados_contratos = {}
        for p in penalidades:
            nome = p['nome_contrato']
            dados_contratos[nome] = {
                'qtd_meses': p['qtd_meses_atraso'],
                'vr_penalidade': p['valor_penalidade']
            }

        # Criar deliberação
        deliberacao = DeliberacaoANS(
            NU_CONTRATO=nu_contrato,
            DT_ESTOQUE=dt_estoque,
            VR_ANS=Decimal(str(vr_ans)),

            # Contrato s/nº
            QTD_MESES_SN=dados_contratos.get('Contrato s/nº', {}).get('qtd_meses'),
            VR_PENALIDADE_SN=Decimal(str(dados_contratos.get('Contrato s/nº', {}).get('vr_penalidade', 0))),

            # Contrato 03/2014
            QTD_MESES_03_2014=dados_contratos.get('Contrato 03/2014', {}).get('qtd_meses'),
            VR_PENALIDADE_03_2014=Decimal(str(dados_contratos.get('Contrato 03/2014', {}).get('vr_penalidade', 0))),

            # Contrato 13/2019
            QTD_MESES_13_2019=dados_contratos.get('Contrato 13/2019', {}).get('qtd_meses'),
            VR_PENALIDADE_13_2019=Decimal(str(dados_contratos.get('Contrato 13/2019', {}).get('vr_penalidade', 0)))
        )

        if deliberacao.salvar():
            # Registrar log
            registrar_log(
                acao='criar',
                entidade='deliberacao_ans',
                entidade_id=nu_contrato,
                descricao=f'Deliberação de Penalidades ANS salva - Contrato {nu_contrato}',
                dados_novos={
                    'nu_contrato': nu_contrato,
                    'vr_ans': str(vr_ans)
                }
            )

            return jsonify({'success': True, 'message': 'Deliberação salva com sucesso!'})
        else:
            return jsonify({'success': False, 'message': 'Erro ao salvar no banco de dados'}), 500

    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


# =====================================================
# ANÁLISE DE OCORRÊNCIAS DE FATURAMENTO
# =====================================================

@sumov_bp.route('/faturamento')
@login_required
def faturamento_index():
    """Dashboard principal de Faturamento"""
    acessos = permissoes_sumov.acessos_do_usuario()
    if not acessos & {'sumov_analise_ocorrencias', 'sumov_ans_glosas'}:
        flash('Você não tem acesso ao Faturamento. Peça ao Superintendente da SUMOV.', 'warning')
        return redirect(url_for('sumov.index'))
    return render_template('sumov/faturamento/index.html', acessos=acessos)


@sumov_bp.route('/faturamento/analise-ocorrencias')
@login_required
def analise_ocorrencias():
    """Lista de ocorrências para análise - agrupadas por STATUS"""
    from app.models.ocorrencias_faturamento import OcorrenciasFaturamento
    from sqlalchemy import text

    # Buscar ocorrências agrupadas por STATUS
    ocorrencias_por_status = OcorrenciasFaturamento.listar_por_status()

    # Buscar ocorrências analisadas (mantém como está)
    analisadas = OcorrenciasFaturamento.listar_analisadas()

    # Calcular total de ocorrências sem análise
    total_sem_analise = sum(len(ocorrencias) for ocorrencias in ocorrencias_por_status.values())

    # Buscar responsáveis distintos para o filtro
    sql_responsaveis = text("""
        SELECT DISTINCT RESPONSAVEL
        FROM BDG.MOV_TB039_SMART_OCORRENCIAS_ANALISAR
        WHERE RESPONSAVEL IS NOT NULL
        ORDER BY RESPONSAVEL
    """)
    resultado_responsaveis = db.session.execute(sql_responsaveis).fetchall()
    responsaveis = [row[0] for row in resultado_responsaveis]

    return render_template('sumov/faturamento/analise_ocorrencias.html',
                           ocorrencias_por_status=ocorrencias_por_status,
                           analisadas=analisadas,
                           total_sem_analise=total_sem_analise,
                           responsaveis=responsaveis)


@sumov_bp.route('/faturamento/analise-ocorrencias/exportar-excel', methods=['POST'])
@login_required
def exportar_excel_ocorrencias():
    """Exporta ocorrências selecionadas para Excel formatado"""
    from app.models.ocorrencias_faturamento import OcorrenciasFaturamento
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.utils import get_column_letter
    from flask import send_file
    from io import BytesIO
    from datetime import datetime
    from app.utils.audit import registrar_log

    try:
        # Capturar abas selecionadas
        abas_selecionadas = request.form.getlist('abas_selecionadas')

        # NOVO: Capturar filtro de responsável (opcional)
        responsavel_filtro = (request.form.get('responsavel_filtro') or '').strip()

        if not abas_selecionadas:
            flash('Nenhuma aba foi selecionada para exportação.', 'warning')
            return redirect(url_for('sumov.analise_ocorrencias'))

        # Buscar dados
        ocorrencias_por_status = OcorrenciasFaturamento.listar_por_status()
        analisadas = OcorrenciasFaturamento.listar_analisadas()

        # NOVO: Função auxiliar para filtrar lista de ocorrências por responsável
        def filtrar_por_responsavel(lista):
            if not responsavel_filtro:
                return lista
            # Strip dos dois lados para neutralizar padding de coluna CHAR no SQL Server
            return [
                o for o in lista
                if (o.RESPONSAVEL or '').strip() == responsavel_filtro
            ]

        # Criar workbook
        wb = Workbook()
        wb.remove(wb.active)  # Remover sheet padrão

        # Estilos para formatação
        header_fill = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
        header_font = Font(color="FFFFFF", bold=True, size=11)
        border = Border(
            left=Side(style='thin'),
            right=Side(style='thin'),
            top=Side(style='thin'),
            bottom=Side(style='thin')
        )
        center_alignment = Alignment(horizontal='center', vertical='center')

        # Função auxiliar para criar sheet formatada
        def criar_sheet(wb, nome_sheet, dados, incluir_houve_faturamento=False):
            ws = wb.create_sheet(title=nome_sheet[:31])  # Limite de 31 caracteres

            # Definir cabeçalhos
            if incluir_houve_faturamento:
                headers = ['Contrato', 'Ocorrência', 'Justificativa', 'Data Justificativa',
                           'Houve Faturamento?', 'Mês/Ano', 'Status', 'Item Serviço', 'OBS',
                           'Estado', 'Responsável']
            else:
                headers = ['Contrato', 'Ocorrência', 'Justificativa', 'Data Justificativa',
                           'Status', 'Item Serviço', 'OBS', 'Estado', 'Responsável']

            # Escrever cabeçalhos
            for col_num, header in enumerate(headers, 1):
                cell = ws.cell(row=1, column=col_num)
                cell.value = header
                cell.fill = header_fill
                cell.font = header_font
                cell.alignment = center_alignment
                cell.border = border

            # Escrever dados
            for row_num, ocorrencia in enumerate(dados, 2):
                cell_contrato = ws.cell(row=row_num, column=1, value=int(ocorrencia.NR_CONTRATO))
                cell_contrato.number_format = '0'
                ws.cell(row=row_num, column=2, value=ocorrencia.nrOcorrencia)
                ws.cell(row=row_num, column=3, value=ocorrencia.dsJustificativa or '-')

                # Data Justificativa
                if ocorrencia.DT_JUSTIFICATIVA:
                    ws.cell(row=row_num, column=4, value=ocorrencia.DT_JUSTIFICATIVA.strftime('%d/%m/%Y'))
                else:
                    ws.cell(row=row_num, column=4, value='-')

                col_offset = 5

                # Se incluir houve faturamento (aba Analisadas)
                if incluir_houve_faturamento:
                    if hasattr(ocorrencia, 'ID_FATURAMENTO'):
                        if ocorrencia.ID_FATURAMENTO == 1:
                            ws.cell(row=row_num, column=5, value='Sim')
                        elif ocorrencia.ID_FATURAMENTO == 0:
                            ws.cell(row=row_num, column=5, value='Não')
                        else:
                            ws.cell(row=row_num, column=5, value='-')
                    else:
                        ws.cell(row=row_num, column=5, value='-')

                    ws.cell(row=row_num, column=6, value=ocorrencia.formatar_mes_ano())
                    col_offset = 7

                # Colunas comuns
                ws.cell(row=row_num, column=col_offset, value=ocorrencia.STATUS or 'Sem Status')
                ws.cell(row=row_num, column=col_offset + 1, value=ocorrencia.ITEM_SERVICO or '-')
                ws.cell(row=row_num, column=col_offset + 2, value=ocorrencia.OBS or '-')
                ws.cell(row=row_num, column=col_offset + 3, value=ocorrencia.DSC_ESTADO or '-')
                ws.cell(row=row_num, column=col_offset + 4, value=ocorrencia.RESPONSAVEL or '-')

                # Aplicar bordas e alinhamento
                for col_num in range(1, len(headers) + 1):
                    cell = ws.cell(row=row_num, column=col_num)
                    cell.border = border
                    if col_num in [1, 2, 4, col_offset, col_offset + 3, col_offset + 4]:
                        cell.alignment = center_alignment

            # Ajustar largura das colunas
            if incluir_houve_faturamento:
                column_widths = [15, 12, 50, 18, 18, 15, 15, 20, 20, 20, 25]
            else:
                column_widths = [15, 12, 50, 18, 15, 20, 20, 20, 25]

            for i, width in enumerate(column_widths, 1):
                ws.column_dimensions[get_column_letter(i)].width = width

            # Congelar primeira linha
            ws.freeze_panes = 'A2'

        # Criar sheets para cada aba selecionada
        for aba_nome in abas_selecionadas:
            if aba_nome == 'Analisadas':
                # NOVO: aplica filtro de responsável antes de gerar a aba
                dados_aba = filtrar_por_responsavel(analisadas)
                criar_sheet(wb, 'Analisadas', dados_aba, incluir_houve_faturamento=True)
            else:
                # Buscar dados do status específico
                if aba_nome in ocorrencias_por_status:
                    # NOVO: aplica filtro de responsável antes de gerar a aba
                    dados_aba = filtrar_por_responsavel(ocorrencias_por_status[aba_nome])
                    criar_sheet(wb, aba_nome, dados_aba, incluir_houve_faturamento=False)

        # Salvar em BytesIO
        output = BytesIO()
        wb.save(output)
        output.seek(0)

        # Nome do arquivo com timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        if responsavel_filtro:
            # Sanitiza o nome do responsável para usar no arquivo
            resp_sanitizado = ''.join(c for c in responsavel_filtro if c.isalnum() or c in ('_', '-')).strip()
            filename = f'Ocorrencias_Faturamento_{resp_sanitizado}_{timestamp}.xlsx'
        else:
            filename = f'Ocorrencias_Faturamento_{timestamp}.xlsx'

        # Registrar log (inclui o filtro de responsável quando houver)
        descricao_log = f'Exportação de ocorrências para Excel - Abas: {", ".join(abas_selecionadas)}'
        if responsavel_filtro:
            descricao_log += f' - Responsável: {responsavel_filtro}'

        registrar_log(
            acao='exportar',
            entidade='ocorrencias_faturamento_excel',
            entidade_id='batch',
            descricao=descricao_log
        )

        return send_file(
            output,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            as_attachment=True,
            download_name=filename
        )

    except Exception as e:
        import traceback
        traceback.print_exc()
        flash(f'Erro ao exportar para Excel: {str(e)}', 'danger')
        return redirect(url_for('sumov.analise_ocorrencias'))




@sumov_bp.route('/faturamento/analise-ocorrencias/analisar/<nr_contrato>/<int:nr_ocorrencia>/<identificador>',
                methods=['GET', 'POST'])
@login_required
def analisar_ocorrencia(nr_contrato, nr_ocorrencia, identificador):
    """Formulário para analisar uma ocorrência específica"""
    from app.models.ocorrencias_faturamento import OcorrenciasFaturamento
    from sqlalchemy import text
    from app.utils.audit import registrar_log

    # Buscar ocorrência específica pelo identificador
    ocorrencia = OcorrenciasFaturamento.buscar_por_identificador(nr_contrato, nr_ocorrencia, identificador)

    if not ocorrencia:
        flash('Ocorrência não encontrada.', 'danger')
        return redirect(url_for('sumov.analise_ocorrencias'))

    if request.method == 'POST':
        try:
            # Capturar dados do formulário
            houve_faturamento = request.form.get('houve_faturamento')
            mes_ano = request.form.get('mes_ano', '').strip()

            # Validações
            if not houve_faturamento:
                flash('Por favor, informe se houve faturamento.', 'warning')
                return redirect(request.url)

            # Determinar ID_FATURAMENTO e MES_ANO_FATURAMENTO
            if houve_faturamento == 'sim':
                # Se SIM: ID_FATURAMENTO = 1 e MES_ANO_FATURAMENTO preenchido
                if not mes_ano:
                    flash('Por favor, informe o mês/ano do faturamento quando houver faturamento.', 'warning')
                    return redirect(request.url)

                id_faturamento = 1

                # Converter mes_ano de MM/YYYY para YYYYMM (formato americano)
                # Exemplo: 05/2025 → 202505
                try:
                    mes, ano = mes_ano.split('/')
                    mes_ano_int = int(f"{ano}{mes}")  # ano primeiro, depois mês
                except:
                    flash('Formato de mês/ano inválido. Use MM/AAAA (Ex: 05/2025)', 'danger')
                    return redirect(request.url)

            else:  # houve_faturamento == 'nao'
                # Se NÃO: ID_FATURAMENTO = 0 e MES_ANO_FATURAMENTO = NULL
                id_faturamento = 0
                mes_ano_int = None

            # ===================================================================
            # CORREÇÃO: Usar SQL bruto puro - tabela não tem chave primária
            # Identificar registro por NR_CONTRATO, nrOcorrencia e dsJustificativa
            # ===================================================================

            # Pegar o valor da justificativa (pode ser NULL)
            justificativa_valor = ocorrencia.dsJustificativa

            # Construir UPDATE com tratamento adequado de NULL
            if justificativa_valor is None:
                # Se justificativa é NULL, usar IS NULL no WHERE
                sql_update = text("""
                    UPDATE BDG.MOV_TB039_SMART_OCORRENCIAS_ANALISAR
                    SET ID_FATURAMENTO = :id_faturamento,
                        MES_ANO_FATURAMENTO = :mes_ano_faturamento
                    WHERE NR_CONTRATO = :nr_contrato
                      AND nrOcorrencia = :nr_ocorrencia
                      AND dsJustificativa IS NULL
                """)

                db.session.execute(sql_update, {
                    'id_faturamento': id_faturamento,
                    'mes_ano_faturamento': mes_ano_int,
                    'nr_contrato': nr_contrato,
                    'nr_ocorrencia': nr_ocorrencia
                })
            else:
                # Se justificativa tem valor, usar comparação normal
                sql_update = text("""
                    UPDATE BDG.MOV_TB039_SMART_OCORRENCIAS_ANALISAR
                    SET ID_FATURAMENTO = :id_faturamento,
                        MES_ANO_FATURAMENTO = :mes_ano_faturamento
                    WHERE NR_CONTRATO = :nr_contrato
                      AND nrOcorrencia = :nr_ocorrencia
                      AND dsJustificativa = :ds_justificativa
                """)

                db.session.execute(sql_update, {
                    'id_faturamento': id_faturamento,
                    'mes_ano_faturamento': mes_ano_int,
                    'nr_contrato': nr_contrato,
                    'nr_ocorrencia': nr_ocorrencia,
                    'ds_justificativa': justificativa_valor
                })

            db.session.commit()

            # Registrar log
            if houve_faturamento == 'sim':
                descricao = f'Análise de ocorrência: Contrato {nr_contrato}, Ocorrência {nr_ocorrencia}, Faturamento: Sim, Mês/Ano: {mes_ano}'
            else:
                descricao = f'Análise de ocorrência: Contrato {nr_contrato}, Ocorrência {nr_ocorrencia}, Faturamento: Não'

            registrar_log(
                acao='editar',
                entidade='ocorrencias_faturamento',
                entidade_id=f"{nr_contrato}-{nr_ocorrencia}",
                descricao=descricao
            )

            flash('Ocorrência analisada com sucesso!', 'success')
            return redirect(url_for('sumov.analise_ocorrencias'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao analisar ocorrência: {str(e)}', 'danger')
            import traceback
            traceback.print_exc()
            return redirect(request.url)

    # GET - Exibir formulário
    return render_template('sumov/faturamento/analisar_form.html',
                           ocorrencia=ocorrencia)


@sumov_bp.route('/faturamento/analise-ocorrencias/editar/<nr_contrato>/<int:nr_ocorrencia>/<identificador>',
                methods=['GET', 'POST'])
@login_required
def editar_ocorrencia(nr_contrato, nr_ocorrencia, identificador):
    """Formulário para editar uma ocorrência já analisada"""
    from app.models.ocorrencias_faturamento import OcorrenciasFaturamento
    from sqlalchemy import text

    # Buscar ocorrência específica pelo identificador
    ocorrencia = OcorrenciasFaturamento.buscar_por_identificador(nr_contrato, nr_ocorrencia, identificador)

    if not ocorrencia:
        flash('Ocorrência não encontrada.', 'danger')
        return redirect(url_for('sumov.analise_ocorrencias'))

    if request.method == 'POST':
        try:
            # Capturar dados do formulário
            houve_faturamento = request.form.get('houve_faturamento')
            mes_ano = request.form.get('mes_ano', '').strip()

            # Validações
            if not houve_faturamento:
                flash('Por favor, informe se houve faturamento.', 'warning')
                return redirect(request.url)

            # Determinar ID_FATURAMENTO e MES_ANO_FATURAMENTO
            if houve_faturamento == 'sim':
                # Se SIM: ID_FATURAMENTO = 1 e MES_ANO_FATURAMENTO preenchido
                if not mes_ano:
                    flash('Por favor, informe o mês/ano do faturamento quando houver faturamento.', 'warning')
                    return redirect(request.url)

                id_faturamento = 1

                # Converter mes_ano de MM/YYYY para YYYYMM (formato americano)
                try:
                    mes, ano = mes_ano.split('/')
                    mes_ano_int = int(f"{ano}{mes}")
                except:
                    flash('Formato de mês/ano inválido. Use MM/AAAA (Ex: 05/2025)', 'danger')
                    return redirect(request.url)

            else:  # houve_faturamento == 'nao'
                # Se NÃO: ID_FATURAMENTO = 0 e MES_ANO_FATURAMENTO = NULL
                id_faturamento = 0
                mes_ano_int = None

            # Atualizar usando ORM diretamente
            ocorrencia.ID_FATURAMENTO = id_faturamento
            ocorrencia.MES_ANO_FATURAMENTO = mes_ano_int
            db.session.commit()

            # Registrar log
            if houve_faturamento == 'sim':
                descricao = f'Edição de ocorrência: Contrato {nr_contrato}, Ocorrência {nr_ocorrencia}, Faturamento: Sim, Mês/Ano: {mes_ano}'
            else:
                descricao = f'Edição de ocorrência: Contrato {nr_contrato}, Ocorrência {nr_ocorrencia}, Faturamento: Não'

            registrar_log(
                acao='editar',
                entidade='ocorrencias_faturamento',
                entidade_id=f"{nr_contrato}-{nr_ocorrencia}",
                descricao=descricao
            )

            flash('Ocorrência editada com sucesso!', 'success')
            return redirect(url_for('sumov.analise_ocorrencias'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao editar ocorrência: {str(e)}', 'danger')
            return redirect(request.url)

    # GET - Exibir formulário com dados preenchidos
    return render_template('sumov/faturamento/editar_form.html',
                           ocorrencia=ocorrencia)


@sumov_bp.route('/faturamento/analise-ocorrencias/atualizar', methods=['POST'])
@login_required
def atualizar_ocorrencias_faturamento():
    """Executa o UPDATE para sincronizar dados analisados com a tabela de faturamento"""
    from app.models.ocorrencias_faturamento import OcorrenciasFaturamento

    try:
        # Contar quantos registros serão sincronizados
        sql_count = text("""
            SELECT COUNT(*)
            FROM BDG.MOV_TB039_SMART_OCORRENCIAS_ANALISAR A
            WHERE A.ID_FATURAMENTO IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 
                  FROM BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO] B
                  WHERE B.NR_CONTRATO = A.NR_CONTRATO
                    AND B.nrOcorrencia = A.nrOcorrencia
                    AND B.ID_FATURAMENTO = A.ID_FATURAMENTO
                    AND (
                        (B.MES_ANO_FATURAMENTO = A.MES_ANO_FATURAMENTO)
                        OR (B.MES_ANO_FATURAMENTO IS NULL AND A.MES_ANO_FATURAMENTO IS NULL)
                    )
              )
        """)

        total_para_sincronizar = db.session.execute(sql_count).scalar()

        if total_para_sincronizar == 0:
            flash('Não há novos registros para sincronizar. Todos os registros analisados já foram processados.',
                  'info')
            return redirect(url_for('sumov.analise_ocorrencias'))

        # Executar UPDATE em 2 etapas
        linhas_afetadas = OcorrenciasFaturamento.atualizar_faturamento_smart()

        # Registrar log
        registrar_log(
            acao='atualizar',
            entidade='faturamento_smart',
            entidade_id='batch',
            descricao=f'Atualização em lote de faturamento SMART - {linhas_afetadas} registros sincronizados (Etapa 1: ID_FATURAMENTO=1, Etapa 2: ID_FATURAMENTO=0)'
        )

        if linhas_afetadas > 0:
            flash(
                f'Sincronização concluída com sucesso! {linhas_afetadas} registro(s) atualizado(s) na tabela de faturamento. Os registros foram removidos da lista de Analisadas.',
                'success')
        else:
            flash('Nenhum registro foi atualizado. Pode haver um problema com a sincronização.', 'warning')

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao atualizar ocorrências: {str(e)}', 'danger')

    return redirect(url_for('sumov.analise_ocorrencias'))


@sumov_bp.route('/faturamento/analise-ocorrencias/teste-duplicidade')
@login_required
def teste_duplicidade_faturamento():
    """Testa duplicidade de contratos na tabela de faturamento - apenas ID_FATURAMENTO = 1"""
    from sqlalchemy import text

    try:
        # Query para buscar contratos duplicados - APENAS ID_FATURAMENTO = 1
        sql = text("""
            SELECT 
                [ID], 
                [DT_REFERENCIA], 
                [fkContratoSISCTR], 
                [nrOcorrencia], 
                [NR_CONTRATO],
                [itemServico], 
                [NO_DESTINO], 
                [DT_ULTIMO_TRAMITE], 
                [NO_DEVEDOR],
                [DT_JUSTIF], 
                [JUST_APRESENT], 
                [ANO_MES_ABERTURA], 
                [ANO_MES_JUSTIF],
                [ID_FATURAMENTO], 
                [MES_ANO_FATURAMENTO], 
                [OBS]
            FROM BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO]
            WHERE ID_FATURAMENTO = 1
              AND NR_CONTRATO IN (
                SELECT NR_CONTRATO 
                FROM BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO] 
                WHERE ID_FATURAMENTO = 1
                  AND MES_ANO_FATURAMENTO IS NOT NULL 
                GROUP BY NR_CONTRATO 
                HAVING COUNT(*) > 1
            )
            ORDER BY NR_CONTRATO, nrOcorrencia
        """)

        resultado = db.session.execute(sql).fetchall()

        # Agrupar por contrato para facilitar visualização
        contratos_duplicados = {}
        for row in resultado:
            # NR_CONTRATO agora está na posição 4 (índice 4) - garantido pela query explícita
            nr_contrato = int(row[4]) if row[4] is not None else 0

            if nr_contrato not in contratos_duplicados:
                contratos_duplicados[nr_contrato] = []
            contratos_duplicados[nr_contrato].append(row)

        return render_template('sumov/faturamento/teste_duplicidade.html',
                               contratos_duplicados=contratos_duplicados,
                               total_duplicados=len(contratos_duplicados))

    except Exception as e:
        import traceback
        traceback.print_exc()
        flash(f'Erro ao executar teste de duplicidade: {str(e)}', 'danger')
        return redirect(url_for('sumov.analise_ocorrencias'))


@sumov_bp.route('/faturamento/teste-duplicidade/editar/<nr_contrato>/<int:nr_ocorrencia>',
                methods=['GET', 'POST'])
@login_required
def editar_faturamento_duplicidade(nr_contrato, nr_ocorrencia):
    """Formulário para editar ID_FATURAMENTO e MES_ANO_FATURAMENTO diretamente na tabela SMART_FATURAMENTO"""
    from sqlalchemy import text
    from app.utils.audit import registrar_log

    try:
        # Buscar o registro específico na tabela MOV_TB034_SMART_FATURAMENTO
        sql_buscar = text("""
            SELECT TOP 1 
                [ID], [DT_REFERENCIA], [fkContratoSISCTR], [nrOcorrencia], [NR_CONTRATO],
                [itemServico], [NO_DESTINO], [DT_ULTIMO_TRAMITE], [NO_DEVEDOR],
                [DT_JUSTIF], [JUST_APRESENT], [ANO_MES_ABERTURA], [ANO_MES_JUSTIF],
                [ID_FATURAMENTO], [MES_ANO_FATURAMENTO], [OBS]
            FROM BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO]
            WHERE NR_CONTRATO = :nr_contrato 
              AND nrOcorrencia = :nr_ocorrencia
            ORDER BY ID DESC
        """)

        resultado = db.session.execute(sql_buscar, {
            'nr_contrato': nr_contrato,
            'nr_ocorrencia': nr_ocorrencia
        }).fetchone()

        if not resultado:
            flash('Registro não encontrado na tabela de faturamento.', 'danger')
            return redirect(url_for('sumov.teste_duplicidade_faturamento'))

        # Converter resultado em dicionário
        registro = {
            'ID': resultado[0],
            'DT_REFERENCIA': resultado[1],
            'fkContratoSISCTR': resultado[2],
            'nrOcorrencia': resultado[3],
            'NR_CONTRATO': resultado[4],
            'itemServico': resultado[5],
            'NO_DESTINO': resultado[6],
            'DT_ULTIMO_TRAMITE': resultado[7],
            'NO_DEVEDOR': resultado[8],
            'DT_JUSTIF': resultado[9],
            'JUST_APRESENT': resultado[10],
            'ANO_MES_ABERTURA': resultado[11],
            'ANO_MES_JUSTIF': resultado[12],
            'ID_FATURAMENTO': resultado[13],
            'MES_ANO_FATURAMENTO': resultado[14],
            'OBS': resultado[15]
        }

        if request.method == 'POST':
            # Capturar dados do formulário
            houve_faturamento = request.form.get('houve_faturamento')
            mes_ano = request.form.get('mes_ano', '').strip()

            # Validações
            if not houve_faturamento:
                flash('Por favor, informe se houve faturamento.', 'warning')
                return redirect(request.url)

            # Determinar ID_FATURAMENTO e MES_ANO_FATURAMENTO
            if houve_faturamento == 'sim':
                # Se SIM: ID_FATURAMENTO = 1 e MES_ANO_FATURAMENTO preenchido
                if not mes_ano:
                    flash('Por favor, informe o mês/ano do faturamento quando houver faturamento.', 'warning')
                    return redirect(request.url)

                id_faturamento = 1

                # Converter mes_ano de MM/YYYY para YYYYMM (formato americano)
                try:
                    mes, ano = mes_ano.split('/')
                    mes_ano_int = int(f"{ano}{mes}")
                except:
                    flash('Formato de mês/ano inválido. Use MM/AAAA (Ex: 05/2025)', 'danger')
                    return redirect(request.url)

            else:  # houve_faturamento == 'nao'
                # Se NÃO: ID_FATURAMENTO = 0 e MES_ANO_FATURAMENTO = NULL
                id_faturamento = 0
                mes_ano_int = None

            # Atualizar o registro na tabela MOV_TB034_SMART_FATURAMENTO
            sql_atualizar = text("""
                UPDATE BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO]
                SET [ID_FATURAMENTO] = :id_faturamento,
                    [MES_ANO_FATURAMENTO] = :mes_ano_faturamento,
                    [OBS] = 'EDITADO VIA DUPLICIDADE'
                WHERE NR_CONTRATO = :nr_contrato 
                  AND nrOcorrencia = :nr_ocorrencia
            """)

            db.session.execute(sql_atualizar, {
                'id_faturamento': id_faturamento,
                'mes_ano_faturamento': mes_ano_int,
                'nr_contrato': nr_contrato,
                'nr_ocorrencia': nr_ocorrencia
            })
            db.session.commit()

            # Registrar log
            if houve_faturamento == 'sim':
                descricao = f'Edição via duplicidade: Contrato {nr_contrato}, Ocorrência {nr_ocorrencia}, Faturamento: Sim, Mês/Ano: {mes_ano}'
            else:
                descricao = f'Edição via duplicidade: Contrato {nr_contrato}, Ocorrência {nr_ocorrencia}, Faturamento: Não'

            registrar_log(
                acao='editar',
                entidade='faturamento_duplicidade',
                entidade_id=f"{nr_contrato}-{nr_ocorrencia}",
                descricao=descricao
            )

            flash('Registro de faturamento editado com sucesso!', 'success')
            return redirect(url_for('sumov.teste_duplicidade_faturamento'))

        # GET - Exibir formulário com dados preenchidos
        return render_template('sumov/faturamento/editar_duplicidade_form.html',
                               registro=registro)

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao editar registro de faturamento: {str(e)}', 'danger')
        return redirect(url_for('sumov.teste_duplicidade_faturamento'))


@sumov_bp.route('/faturamento/analise-ocorrencias/inserir-tabela-final', methods=['POST'])
@login_required
def inserir_tabela_final_faturamento():
    """Insere registros analisados na tabela final com VR_TARIFA = 247.78"""
    from sqlalchemy import text

    try:
        # ETAPA 1: Buscar o maior ID atual
        sql_max = text("""
            SELECT ISNULL(MAX(ID), 0) 
            FROM BDDASHBOARDBI.[BDG].[MOV_TB035_SMART_FATURAMENTO_FINAL]
        """)
        max_id = db.session.execute(sql_max).scalar() or 0
        max_id = int(max_id)  # Garantir que é int puro

        # ETAPA 2: Contar quantos registros serão inseridos
        sql_count = text("""
            SELECT COUNT(*)
            FROM BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO]
            WHERE MES_ANO_FATURAMENTO IS NOT NULL
              AND ID_FATURAMENTO = 1
        """)
        total_para_inserir = db.session.execute(sql_count).scalar() or 0

        if total_para_inserir == 0:
            flash('Não há registros para inserir na tabela final.', 'info')
            return redirect(url_for('sumov.analise_ocorrencias'))

        # ETAPA 3: Inserir usando subquery para gerar o ID
        # Usa (SELECT ISNULL(MAX(ID),0) FROM ...) direto no SQL
        # para evitar problemas com parâmetros bind
        sql_insert = text("""
            INSERT INTO BDDASHBOARDBI.[BDG].[MOV_TB035_SMART_FATURAMENTO_FINAL]
            ([ID], [DT_REFERENCIA], [fkContratoSISCTR], [nrOcorrencia], [NR_CONTRATO], 
             [itemServico], [NO_DESTINO], [DT_ULTIMO_TRAMITE], [NO_DEVEDOR], 
             [DT_JUSTIF], [JUST_APRESENT], [ANO_MES_ABERTURA], [ANO_MES_JUSTIF], 
             [ID_FATURAMENTO], [MES_ANO_FATURAMENTO], [VR_TARIFA], [OBS])
            SELECT 
                (SELECT ISNULL(MAX(ID), 0) FROM BDDASHBOARDBI.[BDG].[MOV_TB035_SMART_FATURAMENTO_FINAL])
                + ROW_NUMBER() OVER (ORDER BY [ID]),
                [DT_REFERENCIA], [fkContratoSISCTR], [nrOcorrencia], [NR_CONTRATO], 
                [itemServico], [NO_DESTINO], [DT_ULTIMO_TRAMITE], [NO_DEVEDOR], 
                [DT_JUSTIF], [JUST_APRESENT], [ANO_MES_ABERTURA], [ANO_MES_JUSTIF], 
                [ID_FATURAMENTO], [MES_ANO_FATURAMENTO], 258.66, [OBS]
            FROM BDDASHBOARDBI.[BDG].[MOV_TB034_SMART_FATURAMENTO]
            WHERE MES_ANO_FATURAMENTO IS NOT NULL
              AND ID_FATURAMENTO = 1
        """)

        result = db.session.execute(sql_insert)
        linhas_inseridas = result.rowcount
        db.session.commit()

        # Registrar log
        try:
            registrar_log(
                acao='inserir',
                entidade='faturamento_final',
                entidade_id='batch',
                descricao=f'Inserção em lote na tabela final - {linhas_inseridas} registros com VR_TARIFA = 247.78'
            )
        except Exception:
            pass  # Log falhar não pode derrubar a operação

        flash(f'Inserção concluída com sucesso! {linhas_inseridas} registro(s) inserido(s) na tabela final.', 'success')

    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        flash(f'Erro ao inserir na tabela final: {str(e)}', 'danger')

    return redirect(url_for('sumov.analise_ocorrencias'))

# =====================================================
# ANS GLOSAS - APURAÇÃO ANS
# =====================================================

@sumov_bp.route('/faturamento/ans-glosas')
@login_required
def ans_glosas():
    from flask import session
    from app.models.ans_apuracao import AnsApuracao, AnsItensFaturamento
    from app.utils.ans_auditoria import registrar_evento_simples, pode_ver_auditoria  # [AUDITORIA]

    CHAVE_SESSAO_DT = 'ans_glosas_dt_apuracao'   # data própria da tela ANS (independente das prévias)

    datas_disponiveis = AnsApuracao.obter_datas_apuracao()
    datas_iso = [str(d)[:10] for d in datas_disponiveis]

    # Prioridade: 1) data da URL  2) última data usada NESTA tela  3) data mais recente
    dt_param = (request.args.get('dt_apuracao') or '').strip()[:10]
    dt_sessao = (session.get(CHAVE_SESSAO_DT) or '').strip()[:10]

    if dt_param:
        dt_apuracao = dt_param
    elif dt_sessao and dt_sessao in datas_iso:
        dt_apuracao = dt_sessao
    elif datas_iso:
        dt_apuracao = datas_iso[0]
    else:
        dt_apuracao = '2025-12-31'

    session[CHAVE_SESSAO_DT] = dt_apuracao

    # [AUDITORIA] registra quem abriu a tela, qual apuração e quando (nunca derruba a página)
    registrar_evento_simples('ACESSO_PAGINA', dt_apuracao=dt_apuracao,
                             mensagem='Acesso à tela ANS Glosas',
                             parametros={'dt_apuracao': dt_apuracao})

    pendentes_por_grupo = AnsApuracao.listar_por_grupo(dt_apuracao)
    analisadas_por_grupo = AnsApuracao.listar_analisadas_por_grupo(dt_apuracao)
    todos_grupos = AnsApuracao.obter_todos_grupos(dt_apuracao)
    stats = AnsApuracao.obter_estatisticas(dt_apuracao)
    itens_faturamento = AnsItensFaturamento.listar_todos()
    resumos_advertencia = {}
    for grp in todos_grupos:
        resumos_advertencia[grp.GRUPO] = AnsApuracao.calcular_resumo_advertencia(dt_apuracao, grp.GRUPO)

    # Verificar se pode concluir e se já foi concluída
    verificacao = AnsApuracao.verificar_apuracao_completa(dt_apuracao, todos_grupos)
    conclusao_existente = AnsApuracao.verificar_conclusao_existente(dt_apuracao)

    # Data de Aplicação da Glosa (TB053) — só existe após a apuração ser concluída.
    dt_aplicacao_glosa = AnsApuracao.obter_dt_aplicacao(dt_apuracao)

    return render_template('sumov/faturamento/ans_glosas.html',
                           pendentes_por_grupo=pendentes_por_grupo,
                           analisadas_por_grupo=analisadas_por_grupo,
                           todos_grupos=todos_grupos, stats=stats,
                           itens_faturamento=itens_faturamento,
                           resumos_advertencia=resumos_advertencia,
                           datas_disponiveis=datas_disponiveis,
                           dt_apuracao=dt_apuracao,
                           verificacao=verificacao,
                           conclusao_existente=conclusao_existente,
                           dt_aplicacao_glosa=dt_aplicacao_glosa,
                           pode_ver_auditoria=pode_ver_auditoria())  # [AUDITORIA]


@sumov_bp.route('/faturamento/ans-glosas/salvar', methods=['POST'])
@login_required
def ans_glosas_salvar():
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB045  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dt = request.form.get('dt_apuracao', '2025-12-31')
        nr = request.form.get('nr_ocorrencia', type=int)
        ja = request.form.get('just_aceita', type=int)
        if nr is None or ja is None:
            registrar_evento_simples('ANALISE_INDIVIDUAL', dt_apuracao=dt, sucesso=False,  # [AUDITORIA]
                                     mensagem='Dados incompletos.',
                                     parametros={'dt_apuracao': dt, 'nr_ocorrencia': nr, 'just_aceita': ja})
            return jsonify({'success': False, 'message': 'Dados incompletos.'}), 400

        # [AUDITORIA] foto da ocorrência ANTES da análise
        aud = AuditoriaAns('ANALISE_INDIVIDUAL', dt_apuracao=dt, nrs=[nr], tabelas=[TB045],
                           parametros={'dt_apuracao': dt, 'nr_ocorrencia': nr, 'just_aceita': ja})

        ok, res = AnsApuracao.salvar_analise(dt, nr, ja)
        if ok:
            registrar_log(acao='editar', entidade='ans_apuracao', entidade_id=nr,
                          descricao=f'ANS - Oc {nr}: Just {"Aceita" if ja == 1 else "Rejeitada"}, Dias={res["qtde_dias"]}, Prazo={"Sim" if res["no_prazo"] == 1 else "Não"}')
            msg = f'Ocorrência {nr} analisada! Just {"aceita" if ja == 1 else "rejeitada"}. Dias: {res["qtde_dias"]}. {"Dentro" if res["no_prazo"] == 1 else "Fora"} do prazo ({res["prazo"]} dias).'
            aud.finalizar(True, msg)  # [AUDITORIA] foto DEPOIS + diferenças
            return jsonify({'success': True, 'message': msg})
        db.session.rollback()  # [AUDITORIA] garante que nada pendente seja gravado junto com a auditoria
        aud.finalizar(False, str(res))  # [AUDITORIA]
        return jsonify({'success': False, 'message': str(res)}), 400
    except Exception as e:
        db.session.rollback()
        import traceback;
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/salvar-lote', methods=['POST'])
@login_required
def ans_glosas_salvar_lote():
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB045  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        if not dados or 'analises' not in dados:
            registrar_evento_simples('ANALISE_LOTE', sucesso=False, mensagem='Dados inválidos')  # [AUDITORIA]
            return jsonify({'success': False, 'message': 'Dados inválidos'}), 400
        dt = dados.get('dt_apuracao', '2025-12-31')
        analises = dados.get('analises', [])
        if not analises:
            registrar_evento_simples('ANALISE_LOTE', dt_apuracao=dt, sucesso=False,  # [AUDITORIA]
                                     mensagem='Nenhuma análise', parametros=dados)
            return jsonify({'success': False, 'message': 'Nenhuma análise'}), 400

        # [AUDITORIA] foto de todas as ocorrências do lote ANTES
        nrs_lote = [a.get('nr_ocorrencia') for a in analises if isinstance(a, dict) and a.get('nr_ocorrencia') is not None]
        aud = AuditoriaAns('ANALISE_LOTE', dt_apuracao=dt, nrs=nrs_lote, tabelas=[TB045], parametros=dados)

        sc, ec, errs = AnsApuracao.salvar_analise_lote(dt, analises)
        registrar_log(acao='editar', entidade='ans_lote', entidade_id='batch',
                      descricao=f'ANS Lote: {sc} ok, {ec} erros')

        # [AUDITORIA] foto DEPOIS; erros individuais ficam na mensagem do evento
        aud.finalizar(ec == 0, f'{sc} ocorrência(s) analisada(s).' + (f' {ec} erro(s): ' + '; '.join(errs) if ec else ''))

        return jsonify(
            {'success': True, 'message': f'{sc} ocorrência(s) analisada(s).', 'sucesso_count': sc, 'erro_count': ec,
             'erros': errs})
    except Exception as e:
        db.session.rollback()
        import traceback;
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/aplicar-advertencia', methods=['POST'])
@login_required
def ans_glosas_aplicar_advertencia():
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB045, TB049  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        dt = dados.get('dt_apuracao', '2025-12-31')
        grupo = dados.get('grupo')
        if grupo is None:
            registrar_evento_simples('ADVERTENCIA', dt_apuracao=dt, sucesso=False,  # [AUDITORIA]
                                     mensagem='Grupo não informado', parametros=dados)
            return jsonify({'success': False, 'message': 'Grupo não informado'}), 400

        # [AUDITORIA] foto do GRUPO inteiro (TB045) + penalidades do grupo (TB049) ANTES
        aud = AuditoriaAns('ADVERTENCIA', dt_apuracao=dt, grupo=grupo, tabelas=[TB045, TB049], parametros=dados)

        ok, res = AnsApuracao.aplicar_advertencia_grupo(dt, grupo)
        if ok:
            msg = f'Grupo {grupo}: Advertência {"APLICADA" if res["sera_advertido"] else "não aplicada"} ({res["percentual"]}%)'
            registrar_log(acao='editar', entidade='ans_advertencia', entidade_id=grupo, descricao=msg)
            aud.finalizar(True, msg)  # [AUDITORIA]
            return jsonify({'success': True, 'message': msg, 'resumo': res})
        db.session.rollback()  # [AUDITORIA]
        aud.finalizar(False, str(res))  # [AUDITORIA]
        return jsonify({'success': False, 'message': res}), 400
    except Exception as e:
        db.session.rollback()
        import traceback;
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/aplicar-reincidencia', methods=['POST'])
@login_required
def ans_glosas_aplicar_reincidencia():
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB045, TB049  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        dt = dados.get('dt_apuracao')
        grupo = dados.get('grupo')
        if not dt or grupo is None:
            registrar_evento_simples('REINCIDENCIA', dt_apuracao=dt, sucesso=False,  # [AUDITORIA]
                                     mensagem='Parâmetros incompletos', parametros=dados)
            return jsonify({'success': False, 'message': 'Parâmetros incompletos'}), 400

        # [AUDITORIA] foto do grupo ANTES
        aud = AuditoriaAns('REINCIDENCIA', dt_apuracao=dt, grupo=grupo, tabelas=[TB045, TB049], parametros=dados)

        ok, res = AnsApuracao.aplicar_reincidencia_grupo(dt, grupo)
        if ok:
            msg = f'Grupo {grupo}: Reincidência processada! {res.get("reinc_marcadas_resultado", 0)} marcada(s). (Anterior: {res.get("dt_anterior", "N/A")})'
            registrar_log(acao='editar', entidade='ans_reincidencia', entidade_id=grupo, descricao=msg)
            aud.finalizar(True, msg)  # [AUDITORIA]
            return jsonify({'success': True, 'message': msg})
        db.session.rollback()  # [AUDITORIA]
        aud.finalizar(False, str(res))  # [AUDITORIA]
        return jsonify({'success': False, 'message': res}), 400
    except Exception as e:
        db.session.rollback()
        import traceback;
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/aplicar-reiteracao', methods=['POST'])
@login_required
def ans_glosas_aplicar_reiteracao():
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB045, TB049  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        dt = dados.get('dt_apuracao')
        grupo = dados.get('grupo')
        if not dt or grupo is None:
            registrar_evento_simples('REITERACAO', dt_apuracao=dt, sucesso=False,  # [AUDITORIA]
                                     mensagem='Parâmetros incompletos', parametros=dados)
            return jsonify({'success': False, 'message': 'Parâmetros incompletos'}), 400

        # [AUDITORIA] foto do grupo ANTES
        aud = AuditoriaAns('REITERACAO', dt_apuracao=dt, grupo=grupo, tabelas=[TB045, TB049], parametros=dados)

        ok, res = AnsApuracao.aplicar_reiteracao_grupo(dt, grupo)
        if ok:
            msg = f'Grupo {grupo}: Reiteração processada! {res.get("reit_marcadas_resultado", 0)} marcada(s). (Anterior: {res.get("dt_anterior", "N/A")})'
            registrar_log(acao='editar', entidade='ans_reiteracao', entidade_id=grupo, descricao=msg)
            aud.finalizar(True, msg)  # [AUDITORIA]
            return jsonify({'success': True, 'message': msg})
        db.session.rollback()  # [AUDITORIA]
        aud.finalizar(False, str(res))  # [AUDITORIA]
        return jsonify({'success': False, 'message': res}), 400
    except Exception as e:
        db.session.rollback()
        import traceback;
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/editar-campo', methods=['POST'])
@login_required
def ans_glosas_editar_campo():
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB045, TB049  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        dt = dados.get('dt_apuracao')
        nr = dados.get('nr_ocorrencia')
        campo = dados.get('campo')
        valor = dados.get('valor')
        if not all([dt, nr is not None, campo, valor is not None]):
            registrar_evento_simples('EDICAO_MANUAL', dt_apuracao=dt, sucesso=False,  # [AUDITORIA]
                                     mensagem='Parâmetros incompletos', parametros=dados)
            return jsonify({'success': False, 'message': 'Parâmetros incompletos'}), 400

        # [AUDITORIA] ocorrência (TB045) + badge do grupo (TB049) ANTES.
        # É aqui que fica gravado o "Sim -> Não" / "Não -> Sim" manual.
        aud = AuditoriaAns('EDICAO_MANUAL', dt_apuracao=dt, nrs=[nr], tabelas=[TB045, TB049], parametros=dados)

        ok, msg = AnsApuracao.editar_campo_individual(dt, int(nr), campo, int(valor))
        if ok:
            registrar_log(acao='editar', entidade='ans_edicao_manual', entidade_id=nr,
                          descricao=f'ANS Edição: Oc {nr}, {campo}={"Sim" if valor == 1 else "Não"}')
            aud.finalizar(True, msg)  # [AUDITORIA]
            return jsonify({'success': True, 'message': msg})
        db.session.rollback()  # [AUDITORIA]
        aud.finalizar(False, msg)  # [AUDITORIA]
        return jsonify({'success': False, 'message': msg}), 400
    except Exception as e:
        db.session.rollback()
        import traceback;
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/concluir', methods=['POST'])
@login_required
def ans_glosas_concluir():
    """Conclui a apuração ANS — pode ser acionado a qualquer momento."""
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB046  # [AUDITORIA]

    # ── Garante que veio JSON ──
    dados = request.get_json(silent=True)
    if not dados:
        registrar_evento_simples('CONCLUSAO', sucesso=False, mensagem='Requisição inválida (JSON ausente)')  # [AUDITORIA]
        return jsonify({'success': False, 'message': 'Requisição inválida (JSON ausente)'}), 400

    aud = None  # [AUDITORIA]
    try:
        dt_apuracao = dados.get('dt_apuracao')
        if not dt_apuracao:
            registrar_evento_simples('CONCLUSAO', sucesso=False, mensagem='Data de apuração não informada',  # [AUDITORIA]
                                     parametros=dados)
            return jsonify({'success': False, 'message': 'Data de apuração não informada'}), 400

        # [AUDITORIA] foto da TB046 ANTES
        aud = AuditoriaAns('CONCLUSAO', dt_apuracao=dt_apuracao, tabelas=[TB046], parametros=dados)

        # Verificar se já foi concluída
        existente = AnsApuracao.verificar_conclusao_existente(dt_apuracao)
        if existente:
            aud.finalizar(False, 'Esta apuração já foi concluída anteriormente.')  # [AUDITORIA]
            return jsonify({'success': False, 'message': 'Esta apuração já foi concluída anteriormente.'}), 400

        # Buscar totais atuais
        todos_grupos = AnsApuracao.obter_todos_grupos(dt_apuracao)
        verificacao = AnsApuracao.verificar_apuracao_completa(dt_apuracao, todos_grupos)

        usuario_id = current_user.id if current_user.is_authenticated else None
        usuario_nome = current_user.nome if current_user.is_authenticated else 'Sistema'

        params = {
            'dt': dt_apuracao,
            'uid': usuario_id,
            'unome': usuario_nome,
            'toc': verificacao.get('total_ocorrencias', 0),
            'tgr': verificacao.get('total_grupos', 0),
            'tadv': verificacao.get('total_advertencias', 0),
            'treinc': verificacao.get('total_reincidencias', 0),
            'treit': verificacao.get('total_reiteracoes', 0),
        }

        sql = text("""
            INSERT INTO BDDASHBOARDBI.BDG.MOV_TB046_ANS_CONCLUSAO
            (DT_APURACAO, DT_CONCLUSAO, USUARIO_ID, USUARIO_NOME,
             TOTAL_OCORRENCIAS, TOTAL_GRUPOS, TOTAL_ADVERTENCIAS,
             TOTAL_REINCIDENCIAS, TOTAL_REITERACOES)
            VALUES (:dt, GETDATE(), :uid, :unome, :toc, :tgr, :tadv, :treinc, :treit)
        """)
        db.session.execute(sql, params)
        db.session.commit()

        try:
            registrar_log(
                acao='concluir',
                entidade='ans_conclusao',
                entidade_id=str(dt_apuracao),
                descricao=(
                    f'ANS Conclusão: {dt_apuracao} — '
                    f'{params["toc"]} ocs, {params["tadv"]} adv, '
                    f'{params["treinc"]} reinc, {params["treit"]} reit'
                )
            )
        except Exception:
            pass  # log falhar não pode derrubar a resposta

        # [AUDITORIA] foto DEPOIS (a nova linha da TB046 vira INCLUSAO)
        aud.finalizar(True, (f'Apuração {dt_apuracao} concluída: {params["toc"]} ocorrências, '
                             f'{params["tgr"]} grupos, {params["tadv"]} adv, '
                             f'{params["treinc"]} reinc, {params["treit"]} reit'))

        return jsonify({
            'success': True,
            'message': (
                f'Apuração {dt_apuracao} concluída com sucesso!\n\n'
                f'Resumo:\n'
                f'• {params["toc"]} ocorrências em {params["tgr"]} grupos\n'
                f'• {params["tadv"]} advertência(s)\n'
                f'• {params["treinc"]} reincidência(s)\n'
                f'• {params["treit"]} reiteração(ões)'
            )
        })

    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro ao concluir: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro ao concluir: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/salvar-justificativa-prestadora', methods=['POST'])
@login_required
def ans_glosas_salvar_justificativa_prestadora():
    """Salva o retorno da prestadora na TB048 (PK: DT_APURACAO + nrOcorrencia)."""
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB048  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        dt = dados.get('dt_apuracao')
        nr = dados.get('nr_ocorrencia')
        retorno = (dados.get('retorno_prest') or '').strip()
        manifestacao = (dados.get('manifestacao_geadi') or '').strip()

        # [AUDITORIA] mesmas validações de antes; a recusa também fica registrada
        erro_validacao = None
        if not dt or nr is None:
            erro_validacao = 'Parâmetros incompletos'
        elif not retorno:
            erro_validacao = 'O retorno da prestadora não pode ficar vazio.'
        elif len(retorno) > 500:
            erro_validacao = 'O retorno excede 500 caracteres.'
        elif len(manifestacao) > 500:
            erro_validacao = 'A manifestação GEADI excede 500 caracteres.'
        if erro_validacao:
            registrar_evento_simples('JUST_PRESTADORA', dt_apuracao=dt, sucesso=False,
                                     mensagem=erro_validacao, parametros=dados, nr_ocorrencia=nr)
            return jsonify({'success': False, 'message': erro_validacao}), 400

        # [AUDITORIA] foto da TB048 da ocorrência ANTES
        aud = AuditoriaAns('JUST_PRESTADORA', dt_apuracao=dt, nrs=[nr], tabelas=[TB048], parametros=dados)

        ok, msg = AnsApuracao.salvar_justificativa_prestadora(
            dt, int(nr), retorno, manifestacao if manifestacao else None
        )
        if ok:
            registrar_log(
                acao='criar',
                entidade='ans_just_prestadora',
                entidade_id=nr,
                descricao=f'ANS Justif. Prestadora: Oc {nr} - {retorno[:100]}'
            )
            aud.finalizar(True, msg)  # [AUDITORIA]
            return jsonify({'success': True, 'message': msg})
        db.session.rollback()  # [AUDITORIA]
        aud.finalizar(False, msg)  # [AUDITORIA]
        return jsonify({'success': False, 'message': msg}), 400

    except Exception as e:
        db.session.rollback()
        import traceback; traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/salvar-dt-aplicacao', methods=['POST'])
@login_required
def ans_glosas_salvar_dt_aplicacao():
    """Upsert da Data de Aplicação da Glosa na TB053 (PK: DT_APURACAO)."""
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log
    from app.utils.ans_auditoria import AuditoriaAns, registrar_evento_simples, TB053  # [AUDITORIA]
    aud = None  # [AUDITORIA]
    try:
        dados = request.get_json()
        dt_apuracao = dados.get('dt_apuracao')
        dt_aplicacao = dados.get('dt_aplicacao')
        if not dt_apuracao or not dt_aplicacao:
            registrar_evento_simples('DT_APLICACAO', dt_apuracao=dt_apuracao, sucesso=False,  # [AUDITORIA]
                                     mensagem='Parâmetros incompletos', parametros=dados)
            return jsonify({'success': False, 'message': 'Parâmetros incompletos'}), 400

        # [AUDITORIA] foto da TB053 ANTES (mostra a data antiga -> data nova)
        aud = AuditoriaAns('DT_APLICACAO', dt_apuracao=dt_apuracao, tabelas=[TB053], parametros=dados)

        ok, msg = AnsApuracao.salvar_dt_aplicacao(dt_apuracao, dt_aplicacao)
        if ok:
            registrar_log(acao='editar', entidade='ans_dt_aplicacao', entidade_id=str(dt_apuracao),
                          descricao=f'ANS Data Aplicação: apuração {dt_apuracao} → aplicação {dt_aplicacao}')
            aud.finalizar(True, msg)  # [AUDITORIA]
            return jsonify({'success': True, 'message': msg})
        db.session.rollback()  # [AUDITORIA]
        aud.finalizar(False, msg)  # [AUDITORIA]
        return jsonify({'success': False, 'message': msg}), 400
    except Exception as e:
        db.session.rollback()
        import traceback; traceback.print_exc()
        if aud:
            aud.finalizar(False, f'Erro: {str(e)}')  # [AUDITORIA]
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


# =====================================================
# ANS GLOSAS - TUTORIAL DAS PENALIDADES
# =====================================================

@sumov_bp.route('/faturamento/ans-glosas/tutorial')
@login_required
def ans_glosas_tutorial():
    """Página de tutorial do processo de penalidades ANS (sem alterar dados)."""
    from flask import session
    from datetime import datetime as _dt
    from app.models.ans_apuracao import AnsApuracao

    # Mesma regra de data da tela ANS Glosas: URL > última usada na tela > mais recente
    datas_iso = [str(d)[:10] for d in AnsApuracao.obter_datas_apuracao()]
    dt_param = (request.args.get('dt_apuracao') or '').strip()[:10]
    dt_sessao = (session.get('ans_glosas_dt_apuracao') or '').strip()[:10]

    if dt_param and dt_param in datas_iso:
        dt_apuracao = dt_param
    elif dt_sessao and dt_sessao in datas_iso:
        dt_apuracao = dt_sessao
    elif datas_iso:
        dt_apuracao = datas_iso[0]
    else:
        dt_apuracao = ''

    try:
        dt_apuracao_br = _dt.strptime(dt_apuracao, '%Y-%m-%d').strftime('%d/%m/%Y') if dt_apuracao else '-'
    except ValueError:
        dt_apuracao_br = dt_apuracao or '-'

    etapas = [
        {'numero': 1, 'titulo_curto': 'Analisar pendentes'},
        {'numero': 2, 'titulo_curto': 'Botões por grupo'},
        {'numero': 3, 'titulo_curto': 'Sim → Não e justificativas'},
        {'numero': 4, 'titulo_curto': 'Concluir apuração'},
        {'numero': 5, 'titulo_curto': 'Data de aplicação'},
    ]

    return render_template('sumov/faturamento/ans_glosas_tutorial.html',
                           dt_apuracao=dt_apuracao,
                           dt_apuracao_br=dt_apuracao_br,
                           etapas=etapas)


@sumov_bp.route('/faturamento/ans-glosas/historico', methods=['POST'])
@login_required
def ans_glosas_historico():
    """
    Histórico de uma ou mais ocorrências em TODAS as datas de apuração (TB045),
    com o status de cada mês (reiterada, reincidida, advertida, sem penalidade,
    pendente ou nada no mês). Somente leitura.
    """
    import re
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.ans_auditoria import registrar_evento_simples  # [AUDITORIA]

    LIMITE = 100
    try:
        dados = request.get_json(silent=True) or {}
        bruto = dados.get('ocorrencias', [])

        # Aceita lista ou texto livre ("123, 456 789") — fica só com os números
        if isinstance(bruto, (list, tuple)):
            bruto = ' '.join(str(x) for x in bruto)
        nrs = []
        for parte in re.findall(r'\d+', str(bruto or '')):
            v = int(parte)
            if v not in nrs:
                nrs.append(v)

        if not nrs:
            return jsonify({'success': False, 'message': 'Informe pelo menos um número de ocorrência.'}), 400
        if len(nrs) > LIMITE:
            return jsonify({'success': False,
                            'message': 'Informe no máximo {} ocorrências por consulta.'.format(LIMITE)}), 400

        historico = AnsApuracao.obter_historico_ocorrencias(nrs)

        registrar_evento_simples('CONSULTA_HISTORICO',  # [AUDITORIA]
                                 mensagem='Histórico de {} ocorrência(s)'.format(len(nrs)),
                                 parametros={'ocorrencias': nrs})

        historico['success'] = True
        return jsonify(historico)
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao consultar o histórico: {}'.format(str(e))}), 500


# =====================================================
# ANS GLOSAS - AUDITORIA (somente admin / moderador)  — FUNÇÕES NOVAS
# =====================================================

from app.utils.ans_auditoria import auditoria_ans_required


@sumov_bp.route('/faturamento/ans-glosas/auditoria')
@login_required
@auditoria_ans_required
def ans_glosas_auditoria():
    from app.models.ans_auditoria import AnsAuditoria
    from app.utils.ans_auditoria import (registrar_evento_simples, ACOES, ORIGENS,
                                         TIPOS_ALTERACAO, TIPOS_VERSAO)

    filtros = AnsAuditoria.ler_filtros(request.args)
    filtros_url = AnsAuditoria.filtros_para_url(filtros)

    aba = request.args.get('aba', 'eventos')
    if aba not in ('eventos', 'alteracoes', 'versoes', 'usuarios'):
        aba = 'eventos'
    pg_ev = request.args.get('pg_ev', 1, type=int) or 1
    pg_alt = request.args.get('pg_alt', 1, type=int) or 1

    # A própria consulta à auditoria também é auditada
    registrar_evento_simples('ACESSO_AUDITORIA', dt_apuracao=filtros.get('dt_apuracao'),
                             mensagem='Consulta à auditoria (aba: {})'.format(aba),
                             parametros=filtros_url)

    try:
        eventos, pag_eventos = AnsAuditoria.listar_eventos(filtros, pg_ev)
        alteracoes, pag_alteracoes = AnsAuditoria.listar_alteracoes(filtros, pg_alt)
        estatisticas = AnsAuditoria.estatisticas(filtros)
        por_usuario = AnsAuditoria.resumo_por_usuario(filtros)
        opcoes = AnsAuditoria.opcoes_filtro()
    except Exception as e:
        import traceback
        traceback.print_exc()
        flash(f'Erro ao carregar a auditoria: {str(e)}', 'danger')
        return redirect(url_for('sumov.ans_glosas'))

    return render_template('sumov/faturamento/ans_glosas_auditoria.html',
                           filtros=filtros,
                           filtros_url=filtros_url,
                           aba=aba,
                           eventos=eventos,
                           pag_eventos=pag_eventos,
                           alteracoes=alteracoes,
                           pag_alteracoes=pag_alteracoes,
                           estatisticas=estatisticas,
                           por_usuario=por_usuario,
                           opcoes=opcoes,
                           rotulos_acoes=ACOES,
                           rotulos_origens=ORIGENS,
                           rotulos_tipos=TIPOS_ALTERACAO,
                           rotulos_versoes=TIPOS_VERSAO)


@sumov_bp.route('/faturamento/ans-glosas/auditoria/evento/<int:id_evento>')
@login_required
@auditoria_ans_required
def ans_glosas_auditoria_evento(id_evento):
    from app.models.ans_auditoria import AnsAuditoria
    try:
        evento = AnsAuditoria.obter_evento(id_evento)
        if not evento:
            return jsonify({'success': False, 'message': 'Evento não encontrado.'}), 404
        return jsonify({'success': True, 'evento': evento})
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/auditoria/versoes')
@login_required
@auditoria_ans_required
def ans_glosas_auditoria_versoes():
    from app.models.ans_auditoria import AnsAuditoria
    from app.utils.ans_auditoria import converter_data, registrar_evento_simples

    dt = converter_data(request.args.get('dt_apuracao'))
    nr = request.args.get('nr_ocorrencia', type=int)
    if not dt or nr is None:
        return jsonify({'success': False, 'message': 'Informe a data de apuração e o nº da ocorrência.'}), 400
    try:
        historico = AnsAuditoria.historico_versoes(dt, nr)
        registrar_evento_simples('ACESSO_AUDITORIA', dt_apuracao=dt, nr_ocorrencia=nr,
                                 mensagem='Consulta ao histórico de versões da ocorrência {}'.format(nr),
                                 parametros={'dt_apuracao': dt.strftime('%Y-%m-%d'), 'nr_ocorrencia': nr})
        return jsonify({'success': True, 'historico': historico})
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Erro: {str(e)}'}), 500


@sumov_bp.route('/faturamento/ans-glosas/auditoria/exportar')
@login_required
@auditoria_ans_required
def ans_glosas_auditoria_exportar():
    from io import BytesIO
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    from app.models.ans_auditoria import AnsAuditoria
    from app.utils.ans_auditoria import registrar_evento_simples

    filtros = AnsAuditoria.ler_filtros(request.args)
    filtros_url = AnsAuditoria.filtros_para_url(filtros)
    try:
        eventos, alteracoes = AnsAuditoria.exportar(filtros)

        wb = Workbook()
        cabecalho_fonte = Font(bold=True, color='FFFFFF')
        cabecalho_fundo = PatternFill('solid', fgColor='2C3E6B')

        def montar_aba(ws, colunas, linhas):
            ws.append([c[0] for c in colunas])
            for cel in ws[1]:
                cel.font = cabecalho_fonte
                cel.fill = cabecalho_fundo
                cel.alignment = Alignment(horizontal='center', vertical='center')
            for item in linhas:
                ws.append([item.get(c[1]) for c in colunas])
            for idx, coluna in enumerate(colunas, start=1):
                letra = ws.cell(row=1, column=idx).column_letter
                ws.column_dimensions[letra].width = coluna[2]
            ws.freeze_panes = 'A2'
            ws.auto_filter.ref = ws.dimensions

        ws_ev = wb.active
        ws_ev.title = 'Eventos'
        montar_aba(ws_ev, [
            ('ID Evento', 'id_evento', 11), ('Data/Hora', 'dt_evento', 20),
            ('Usuário', 'usuario_nome', 28), ('E-mail', 'usuario_email', 30),
            ('Perfil', 'usuario_perfil', 12), ('Ação', 'acao_rotulo', 32),
            ('Origem', 'origem_rotulo', 24), ('Apuração', 'dt_apuracao', 12),
            ('Grupo', 'grupo', 8), ('Ocorrência', 'nr_ocorrencia', 12),
            ('Sucesso', 'sucesso', 9), ('Registros afetados', 'qtde_registros', 12),
            ('Campos alterados', 'qtde_campos', 12), ('Mensagem', 'mensagem', 60),
            ('IP', 'ip', 16), ('Rota', 'rota', 40), ('Duração (ms)', 'duracao_ms', 12),
        ], [dict(e, sucesso='Sim' if e['sucesso'] else 'Não') for e in eventos])

        ws_alt = wb.create_sheet('Alterações')
        montar_aba(ws_alt, [
            ('ID Alteração', 'id_alteracao', 12), ('ID Evento', 'id_evento', 11),
            ('Data/Hora', 'dt_alteracao', 20), ('Usuário', 'usuario_nome', 28),
            ('Ação', 'acao_rotulo', 32), ('Origem', 'origem_rotulo', 24),
            ('Tabela', 'tabela_rotulo', 30), ('Apuração', 'dt_apuracao', 12),
            ('Grupo', 'grupo', 8), ('Ocorrência', 'nr_ocorrencia', 12),
            ('Operação', 'operacao', 10), ('Campo', 'campo', 22),
            ('Valor anterior', 'valor_anterior', 30), ('Valor novo', 'valor_novo', 30),
            ('Tipo de alteração', 'tipo_rotulo', 20),
        ], alteracoes)

        saida = BytesIO()
        wb.save(saida)
        saida.seek(0)

        registrar_evento_simples('EXPORTACAO_AUDITORIA', dt_apuracao=filtros.get('dt_apuracao'),
                                 mensagem='Exportação: {} eventos e {} alterações'.format(len(eventos), len(alteracoes)),
                                 parametros=filtros_url)

        nome = 'auditoria_ans_glosas_{}.xlsx'.format(datetime.now().strftime('%Y%m%d_%H%M%S'))
        return send_file(saida,
                         mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                         as_attachment=True,
                         download_name=nome)
    except Exception as e:
        import traceback
        traceback.print_exc()
        registrar_evento_simples('EXPORTACAO_AUDITORIA', dt_apuracao=filtros.get('dt_apuracao'),
                                 sucesso=False, mensagem=f'Erro: {str(e)}', parametros=filtros_url)
        flash(f'Erro ao exportar a auditoria: {str(e)}', 'danger')
        return redirect(url_for('sumov.ans_glosas_auditoria', **filtros_url))


# =====================================================
# ANS GLOSAS - PRÉVIAS (MOV_TB059_PREVIAS_ANS_GLOSA_FATURAMENTO) — FUNÇÕES NOVAS
# =====================================================

@sumov_bp.route('/faturamento/ans-glosas/previas')
@login_required
def ans_glosas_previas():
    from flask import session
    from app.models.ans_previas import AnsPrevias, CABECALHOS
    from app.utils.ans_auditoria import registrar_evento_simples, converter_data

    CHAVE_SESSAO_DT = 'ans_previas_dt_apuracao'   # data própria da tela de Prévias (independente da ANS)

    try:
        datas = AnsPrevias.obter_datas()
    except Exception as e:
        import traceback
        traceback.print_exc()
        flash(f'Erro ao carregar as prévias: {str(e)}', 'danger')
        return redirect(url_for('sumov.ans_glosas'))

    datas_iso = [d.strftime('%Y-%m-%d') for d in datas]

    # Prioridade: 1) data da URL  2) última data usada NESTA tela  3) data mais recente
    dt_param = converter_data(request.args.get('dt_apuracao'))
    dt_selecionada = dt_param.strftime('%Y-%m-%d') if dt_param else ''
    if not dt_selecionada:
        dt_selecionada = (session.get(CHAVE_SESSAO_DT) or '').strip()[:10]
    if dt_selecionada not in datas_iso:
        dt_selecionada = datas_iso[0] if datas_iso else ''

    if dt_selecionada:
        session[CHAVE_SESSAO_DT] = dt_selecionada

    filtros = AnsPrevias.ler_filtros(request.args)
    filtros_url = {k: str(v) for k, v in filtros.items() if v is not None and v != ''}

    registros, resumo, opcoes = [], None, {'grupos': [], 'previas': []}
    if dt_selecionada:
        try:
            registros = AnsPrevias.listar(dt_selecionada, filtros)
            resumo = AnsPrevias.resumo(dt_selecionada, filtros)
            opcoes = AnsPrevias.obter_opcoes(dt_selecionada)
        except Exception as e:
            db.session.rollback()
            import traceback
            traceback.print_exc()
            flash(f'Erro ao consultar as prévias: {str(e)}', 'danger')

    registrar_evento_simples('ACESSO_PREVIAS', dt_apuracao=dt_selecionada or None,
                             mensagem='Consulta às prévias ANS ({} registros)'.format(len(registros)),
                             parametros=dict(filtros_url, dt_apuracao=dt_selecionada))

    return render_template('sumov/faturamento/ans_glosas_previas.html',
                           datas=[{'valor': d.strftime('%Y-%m-%d'), 'rotulo': d.strftime('%d/%m/%Y')} for d in datas],
                           dt_selecionada=dt_selecionada,
                           filtros_url=filtros_url,
                           registros=registros,
                           resumo=resumo,
                           opcoes=opcoes,
                           cabecalhos=CABECALHOS)


@sumov_bp.route('/faturamento/ans-glosas/previas/exportar')
@login_required
def ans_glosas_previas_exportar():
    from io import BytesIO
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    from app.models.ans_previas import AnsPrevias, CABECALHOS
    from app.utils.ans_auditoria import registrar_evento_simples, converter_data

    dt = converter_data(request.args.get('dt_apuracao'))
    filtros = AnsPrevias.ler_filtros(request.args)
    filtros_url = {k: str(v) for k, v in filtros.items() if v is not None and v != ''}
    if not dt:
        flash('Selecione a data de apuração para exportar.', 'warning')
        return redirect(url_for('sumov.ans_glosas_previas', **filtros_url))

    dt_iso = dt.strftime('%Y-%m-%d')
    try:
        registros = AnsPrevias.listar(dt_iso, filtros)

        wb = Workbook()
        ws = wb.active
        ws.title = 'Prévias ANS'
        ws.append([c[0] for c in CABECALHOS])
        for cel in ws[1]:
            cel.font = Font(bold=True, color='FFFFFF')
            cel.fill = PatternFill('solid', fgColor='2C3E6B')
            cel.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)
        for r in registros:
            ws.append([r.get(c[1]) for c in CABECALHOS])
        for idx, (rotulo, coluna) in enumerate(CABECALHOS, start=1):
            letra = ws.cell(row=1, column=idx).column_letter
            ws.column_dimensions[letra].width = 60 if coluna == 'DSC_JUSTIFICATIVA' else max(12, len(rotulo) + 2)
        ws.freeze_panes = 'A2'
        ws.auto_filter.ref = ws.dimensions

        saida = BytesIO()
        wb.save(saida)
        saida.seek(0)

        registrar_evento_simples('EXPORTACAO_PREVIAS', dt_apuracao=dt_iso,
                                 mensagem='Exportação das prévias: {} registros'.format(len(registros)),
                                 parametros=dict(filtros_url, dt_apuracao=dt_iso))

        nome = 'previas_ans_glosas_{}_{}.xlsx'.format(dt.strftime('%Y%m%d'), datetime.now().strftime('%Y%m%d_%H%M%S'))
        return send_file(saida,
                         mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                         as_attachment=True,
                         download_name=nome)
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        registrar_evento_simples('EXPORTACAO_PREVIAS', dt_apuracao=dt_iso, sucesso=False,
                                 mensagem=f'Erro: {str(e)}', parametros=dict(filtros_url, dt_apuracao=dt_iso))
        flash(f'Erro ao exportar as prévias: {str(e)}', 'danger')
        return redirect(url_for('sumov.ans_glosas_previas', dt_apuracao=dt_iso, **filtros_url))


@sumov_bp.route('/faturamento/ans-glosas/previas/comparacao')
@login_required
def ans_glosas_comparacao():
    """
    Teste Prévia x Apuração: lista as ocorrências que estão na view de prévia
    (MOV_VW008_PREVIA_ANS) e NÃO estão na apuração (TB045) na mesma data de referência.
    Somente leitura.
    """
    from app.models.ans_previas import AnsPrevias, CABECALHOS
    from app.utils.ans_auditoria import registrar_evento_simples, converter_data  # [AUDITORIA]

    try:
        datas = AnsPrevias.obter_datas_apuracao()
    except Exception as e:
        import traceback
        traceback.print_exc()
        flash('Erro ao carregar as datas de apuração: {}'.format(str(e)), 'danger')
        return redirect(url_for('sumov.ans_glosas'))

    datas_iso = [d.strftime('%Y-%m-%d') for d in datas]

    # Data de referência: a que veio da ANS Glosas / seletor; senão a apuração mais recente
    dt_obj = converter_data(request.args.get('dt_apuracao'))
    dt_pedida = dt_obj.strftime('%Y-%m-%d') if dt_obj else ''
    dt_selecionada = dt_pedida if dt_pedida in datas_iso else (datas_iso[0] if datas_iso else '')

    registros, erro = [], None
    if dt_selecionada:
        try:
            registros = AnsPrevias.previa_fora_da_apuracao(dt_selecionada)
            registrar_evento_simples('COMPARACAO_PREVIAS', dt_apuracao=dt_selecionada,  # [AUDITORIA]
                                     mensagem='Teste prévia x apuração: {} registro(s)'.format(len(registros)),
                                     parametros={'dt_apuracao': dt_selecionada})
        except Exception as e:
            db.session.rollback()
            import traceback
            traceback.print_exc()
            erro = str(e)

    return render_template('sumov/faturamento/ans_glosas_comparacao.html',
                           datas=[{'valor': d.strftime('%Y-%m-%d'), 'rotulo': d.strftime('%d/%m/%Y')} for d in datas],
                           dt_selecionada=dt_selecionada,
                           dt_selecionada_br=(datetime.strptime(dt_selecionada, '%Y-%m-%d').strftime('%d/%m/%Y')
                                              if dt_selecionada else ''),
                           registros=registros,
                           erro=erro,
                           cabecalhos=CABECALHOS)




# =====================================================
# CONSULTAR VENDAS DE IMÓVEIS (RM/TOTVS)
# =====================================================

@sumov_bp.route('/consultar-vendas')
@login_required
def consultar_vendas():
    """
    Consulta de vendas de imóveis (MOV_TB023_VENDA_IMOVEIS_RM_TOTVS).
    Todos os filtros são aplicados no banco (SQL Server) via query
    parametrizada. O template apenas renderiza o que vem do backend.
    """
    from sqlalchemy import text

    # ---- Captura dos filtros enviados via GET ----
    nu_imovel = (request.args.get('nu_imovel') or '').strip()
    situacao = (request.args.get('situacao') or '').strip()
    dt_ini = (request.args.get('dt_ini') or '').strip()
    dt_fim = (request.args.get('dt_fim') or '').strip()
    vr_min_raw = (request.args.get('vr_min') or '').strip()
    vr_max_raw = (request.args.get('vr_max') or '').strip()

    # Conversão segura de valor (aceita "1234.56" e "1234,56")
    def _to_float(valor):
        if not valor:
            return None
        try:
            return float(valor.replace(',', '.'))
        except (ValueError, AttributeError):
            return None

    vr_min = _to_float(vr_min_raw)
    vr_max = _to_float(vr_max_raw)

    # Formatação de moeda no padrão brasileiro (feita no backend)
    def _fmt_moeda(valor):
        if valor is None:
            return '0,00'
        return ('{:,.2f}'.format(float(valor))
                .replace(',', 'X').replace('.', ',').replace('X', '.'))

    # ---- Query base + filtros dinâmicos (parametrizados) ----
    sql = """
        SELECT
            VEN.DT_REFERENCIA,
            VEN.NU_IMOVEL,
            VEN.VR_VENDA,
            VEN.DT_VENDA,
            COD.DSC_SIT_VENDA
        FROM [BDG].[MOV_TB023_VENDA_IMOVEIS_RM_TOTVS] VEN
        INNER JOIN [BDG].[PAR_TB018_SITUACAO_VENDA_IMOVEIS] COD
            ON VEN.CO_SITUACAO_VENDA = COD.CO_SIT_VENDA
        WHERE 1 = 1
    """
    params = {}

    if nu_imovel:
        sql += " AND CAST(VEN.NU_IMOVEL AS VARCHAR(50)) LIKE :nu_imovel"
        params['nu_imovel'] = '%' + nu_imovel + '%'
    if situacao:
        sql += " AND COD.DSC_SIT_VENDA = :situacao"
        params['situacao'] = situacao
    if dt_ini:
        sql += " AND VEN.DT_VENDA >= :dt_ini"
        params['dt_ini'] = dt_ini
    if dt_fim:
        sql += " AND VEN.DT_VENDA <= :dt_fim"
        params['dt_fim'] = dt_fim
    if vr_min is not None:
        sql += " AND VEN.VR_VENDA >= :vr_min"
        params['vr_min'] = vr_min
    if vr_max is not None:
        sql += " AND VEN.VR_VENDA <= :vr_max"
        params['vr_max'] = vr_max

    sql += " ORDER BY VEN.NU_IMOVEL, VEN.DT_VENDA"

    # ---- Execução da consulta principal ----
    vendas = []
    valor_total = 0.0
    try:
        resultado = db.session.execute(text(sql), params).fetchall()
        for row in resultado:
            vr = float(row.VR_VENDA) if row.VR_VENDA is not None else 0.0
            valor_total += vr
            vendas.append({
                'dt_referencia': row.DT_REFERENCIA,
                'nu_imovel': row.NU_IMOVEL,
                'vr_venda': vr,
                'vr_venda_fmt': _fmt_moeda(vr),
                'dt_venda': row.DT_VENDA,
                'dsc_sit_venda': row.DSC_SIT_VENDA,
            })
    except Exception as e:
        import traceback
        traceback.print_exc()
        flash('Erro ao consultar as vendas: {}'.format(str(e)), 'danger')
        vendas = []
        valor_total = 0.0

    # ---- Situações para o filtro (DISTINCT direto do banco) ----
    situacoes = []
    try:
        sql_sit = text("""
            SELECT DISTINCT DSC_SIT_VENDA
            FROM [BDG].[PAR_TB018_SITUACAO_VENDA_IMOVEIS]
            WHERE DSC_SIT_VENDA IS NOT NULL
            ORDER BY DSC_SIT_VENDA
        """)
        situacoes = [r[0] for r in db.session.execute(sql_sit).fetchall()]
    except Exception as e:
        import traceback
        traceback.print_exc()
        situacoes = []

    return render_template(
        'sumov/consultar_vendas/index.html',
        vendas=vendas,
        situacoes=situacoes,
        total_registros=len(vendas),
        valor_total=_fmt_moeda(valor_total),
        filtros={
            'nu_imovel': nu_imovel,
            'situacao': situacao,
            'dt_ini': dt_ini,
            'dt_fim': dt_fim,
            'vr_min': vr_min_raw,
            'vr_max': vr_max_raw,
        }
    )
# =====================================================
# DESPESAS PAGAS PÓS VENDA  (com paginação 30 em 30)
# =====================================================

PAGE_SIZE_DPV = 30


def _fmt_moeda_br(valor):
    if valor is None:
        return '0,00'
    return ('{:,.2f}'.format(float(valor))
            .replace(',', 'X').replace('.', ',').replace('X', '.'))


def _filtros_despesas_pos_venda():
    return {
        'nr_contrato': (request.args.get('nr_contrato') or '').strip(),
        'nr_ocorrencia': (request.args.get('nr_ocorrencia') or '').strip(),
        'nu_imovel': (request.args.get('nu_imovel') or '').strip(),
        'situacao_venda': (request.args.get('situacao_venda') or '').strip(),
        'situacao_acerto': (request.args.get('situacao_acerto') or '').strip(),
        'ano_venda': (request.args.get('ano_venda') or '').strip(),        # NOVO
        'item_servico': (request.args.get('item_servico') or '').strip(),  # NOVO
        'dt_ini': (request.args.get('dt_ini') or '').strip(),
        'dt_fim': (request.args.get('dt_fim') or '').strip(),
    }

def _anos_venda_lista():
    from sqlalchemy import text
    try:
        rows = db.session.execute(text("""
            SELECT DISTINCT YEAR(DT_VENDA) AS ANO
            FROM [BDG].[MOV_VW010_PGTO_DESPESAS_POS_VENDA]
            WHERE DT_VENDA IS NOT NULL
            ORDER BY ANO DESC
        """)).fetchall()
        return [r[0] for r in rows]
    except Exception:
        import traceback
        traceback.print_exc()
        return []


def _itens_servico_lista():
    from sqlalchemy import text
    try:
        rows = db.session.execute(text("""
            SELECT DISTINCT DSC_ITEM_SERVICO
            FROM [BDG].[MOV_VW010_PGTO_DESPESAS_POS_VENDA]
            WHERE DSC_ITEM_SERVICO IS NOT NULL
            ORDER BY DSC_ITEM_SERVICO
        """)).fetchall()
        return [r[0] for r in rows]
    except Exception:
        import traceback
        traceback.print_exc()
        return []


def _where_despesas_pos_venda(filtros):
    """
    Monta o WHERE e os parâmetros a partir dos filtros.
    Reaproveitado pela listagem, paginação, totais e resumo por situação,
    então qualquer filtro adicionado aqui vale para todos automaticamente.
    """
    where = " WHERE 1 = 1"
    params = {}

    if filtros.get('nr_contrato'):
        where += " AND CAST(VW.NR_CONTRATO AS VARCHAR(50)) LIKE :nr_contrato"
        params['nr_contrato'] = '%' + filtros['nr_contrato'] + '%'

    if filtros.get('nr_ocorrencia'):
        where += " AND CAST(VW.NR_OCORRENCIA AS VARCHAR(50)) LIKE :nr_ocorrencia"
        params['nr_ocorrencia'] = '%' + filtros['nr_ocorrencia'] + '%'

    if filtros.get('nu_imovel'):
        where += " AND CAST(VW.NU_IMOVEL AS VARCHAR(50)) LIKE :nu_imovel"
        params['nu_imovel'] = '%' + filtros['nu_imovel'] + '%'

    if filtros.get('situacao_venda'):
        where += " AND VW.DSC_SIT_VENDA = :situacao_venda"
        params['situacao_venda'] = filtros['situacao_venda']

    sa = filtros.get('situacao_acerto')
    if sa == '__NAO__':
        where += " AND SIT.ID_SITUACAO IS NULL"
    elif sa:
        where += " AND SIT.ID_SITUACAO = :situacao_acerto"
        params['situacao_acerto'] = sa

    if filtros.get('ano_venda'):
        where += " AND YEAR(VW.DT_VENDA) = :ano_venda"
        params['ano_venda'] = int(filtros['ano_venda'])

    if filtros.get('item_servico'):
        where += " AND VW.DSC_ITEM_SERVICO = :item_servico"
        params['item_servico'] = filtros['item_servico']

    if filtros.get('dt_ini'):
        where += " AND VW.DT_LANCAMENTO_PAGAMENTO >= :dt_ini"
        params['dt_ini'] = filtros['dt_ini']

    if filtros.get('dt_fim'):
        where += " AND VW.DT_LANCAMENTO_PAGAMENTO <= :dt_fim"
        params['dt_fim'] = filtros['dt_fim']

    return where, params


def _buscar_pagina_despesas_pos_venda(filtros, offset, limit):
    """Busca uma página (OFFSET/FETCH) da view + situação salva (inclui OBS)."""
    from sqlalchemy import text
    where, params = _where_despesas_pos_venda(filtros)
    offset = int(offset)
    limit = int(limit)
    sql = ("""
        SELECT
            VW.DT_REFERENCIA, VW.NR_CONTRATO, VW.NR_OCORRENCIA, VW.DSC_ITEM_SERVICO,
            VW.DT_LANCAMENTO_PAGAMENTO, VW.VR_DESPESA, VW.NU_IMOVEL, VW.VR_VENDA,
            VW.DT_VENDA, VW.DSC_SIT_VENDA,
            SIT.ID_SITUACAO AS ID_SITUACAO_ACERTO,
            SIT.DSC_SITUACAO AS DSC_SITUACAO_ACERTO,
            SIT.OBS AS OBS,
            SIT.COMENTARIO AS COMENTARIO
        FROM [BDG].[MOV_VW010_PGTO_DESPESAS_POS_VENDA] VW
        LEFT JOIN [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA] SIT
            ON SIT.nrOcorrencia = VW.NR_OCORRENCIA
    """ + where + """
        ORDER BY VW.NR_CONTRATO, VW.NR_OCORRENCIA
        OFFSET """ + str(offset) + """ ROWS FETCH NEXT """ + str(limit) + """ ROWS ONLY
    """)
    return db.session.execute(text(sql), params).fetchall()


def _totais_despesas_pos_venda(filtros):
    """Totais (contagem, classificados e valor) do conjunto filtrado."""
    from sqlalchemy import text
    where, params = _where_despesas_pos_venda(filtros)
    sql = ("""
        SELECT
            COUNT(1) AS TOTAL,
            SUM(CASE WHEN SIT.ID_SITUACAO IS NOT NULL THEN 1 ELSE 0 END) AS CLASSIF,
            SUM(VW.VR_DESPESA) AS VALOR
        FROM [BDG].[MOV_VW010_PGTO_DESPESAS_POS_VENDA] VW
        LEFT JOIN [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA] SIT
            ON SIT.nrOcorrencia = VW.NR_OCORRENCIA
    """ + where)
    row = db.session.execute(text(sql), params).fetchone()
    total = row.TOTAL or 0
    classif = row.CLASSIF or 0
    valor = float(row.VALOR) if row.VALOR is not None else 0.0
    return total, classif, valor


def _linha_despesa_para_dict(row):
    """Converte uma linha do banco em dict (datas/valores já formatados)."""
    vr_desp = float(row.VR_DESPESA) if row.VR_DESPESA is not None else 0.0
    vr_vnd = float(row.VR_VENDA) if row.VR_VENDA is not None else 0.0
    return {
        'dt_referencia': row.DT_REFERENCIA.strftime('%d/%m/%Y') if row.DT_REFERENCIA else '-',
        'nr_contrato': row.NR_CONTRATO,
        'nr_ocorrencia': row.NR_OCORRENCIA,
        'dsc_item_servico': row.DSC_ITEM_SERVICO or '-',
        'dt_lancamento_pagamento': row.DT_LANCAMENTO_PAGAMENTO.strftime('%d/%m/%Y') if row.DT_LANCAMENTO_PAGAMENTO else '-',
        'vr_despesa_fmt': _fmt_moeda_br(vr_desp),
        'nu_imovel': row.NU_IMOVEL,
        'vr_venda_fmt': _fmt_moeda_br(vr_vnd),
        'dt_venda': row.DT_VENDA.strftime('%d/%m/%Y') if row.DT_VENDA else '-',
        'dsc_sit_venda': row.DSC_SIT_VENDA or '-',
        'id_situacao_acerto': row.ID_SITUACAO_ACERTO,
        'dsc_situacao_acerto': row.DSC_SITUACAO_ACERTO,
        'obs': row.OBS,  # NOVO
        'comentario': row.COMENTARIO,
    }


def _situacoes_acerto_lista():
    from sqlalchemy import text
    try:
        rows = db.session.execute(text("""
            SELECT ID_SITUACAO, DSC_SITUACAO
            FROM [BDG].[PAR_TB032_SITUACAO_ACERTO_PGTO_POSVENDA]
            WHERE DSC_SITUACAO IS NOT NULL
            ORDER BY DSC_SITUACAO
        """)).fetchall()
        return [{'id': r[0], 'dsc': r[1]} for r in rows]
    except Exception:
        import traceback
        traceback.print_exc()
        return []


def _situacoes_venda_lista():
    from sqlalchemy import text
    try:
        rows = db.session.execute(text("""
            SELECT DISTINCT DSC_SIT_VENDA
            FROM [BDG].[MOV_VW010_PGTO_DESPESAS_POS_VENDA]
            WHERE DSC_SIT_VENDA IS NOT NULL
            ORDER BY DSC_SIT_VENDA
        """)).fetchall()
        return [r[0] for r in rows]
    except Exception:
        import traceback
        traceback.print_exc()
        return []

# Situações de acerto que entram NEGATIVAS apenas no Resumo por Situação.
# A comparação é feita sem acento e em maiúsculas, para não depender de
# como a descrição está gravada na PAR_TB032.
SITUACOES_NEGATIVAS_RESUMO_DPV = ('DEVOLVIDO',)

# Situações que entram sempre POSITIVAS no Resumo por Situação.
SITUACOES_POSITIVAS_RESUMO_DPV = ('PERDA',)


def _normalizar_texto_dpv(texto):
    """Remove acentos, espaços extras e deixa em maiúsculas (para comparação)."""
    import unicodedata
    if texto is None:
        return ''
    t = unicodedata.normalize('NFKD', str(texto))
    t = ''.join(c for c in t if not unicodedata.combining(c))
    return t.strip().upper()


def _resumo_situacoes_despesas_pos_venda(filtros):
    """
    Resumo por situação de acerto (respeita os filtros ativos):
    quantidade, soma de VR_DESPESA e soma de VR_VENDA.
    NULL (sem classificação) vira a linha 'Não classificadas'.

    Regra do resumo: a situação 'Devolvido' é exibida com valor NEGATIVO
    e 'Perda' com valor POSITIVO; o TOTAL GERAL já considera esses sinais.
    Isso vale SOMENTE para este resumo. Listagem, cards e salvamento
    continuam com os valores originais do banco.
    """
    from sqlalchemy import text
    where, params = _where_despesas_pos_venda(filtros)
    sql = ("""
        SELECT
            SIT.ID_SITUACAO AS ID_SITUACAO,
            SIT.DSC_SITUACAO AS DSC_SITUACAO,
            COUNT(1) AS QTD,
            SUM(VW.VR_DESPESA) AS VR_DESPESA,
            SUM(VW.VR_VENDA) AS VR_VENDA
        FROM [BDG].[MOV_VW010_PGTO_DESPESAS_POS_VENDA] VW
        LEFT JOIN [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA] SIT
            ON SIT.nrOcorrencia = VW.NR_OCORRENCIA
    """ + where + """
        GROUP BY SIT.ID_SITUACAO, SIT.DSC_SITUACAO
        ORDER BY CASE WHEN SIT.ID_SITUACAO IS NULL THEN 1 ELSE 0 END,
                 SIT.DSC_SITUACAO
    """)

    linhas = db.session.execute(text(sql), params).fetchall()

    resumo = []
    total_qtd = 0
    total_despesa = 0.0
    total_venda = 0.0
    for l in linhas:
        classificada = l.ID_SITUACAO is not None
        qtd = l.QTD or 0
        vr_desp = float(l.VR_DESPESA) if l.VR_DESPESA is not None else 0.0
        vr_vnd = float(l.VR_VENDA) if l.VR_VENDA is not None else 0.0

        # Devolvido entra negativo; Perda entra positivo (somente no resumo)
        dsc_norm = _normalizar_texto_dpv(l.DSC_SITUACAO) if classificada else ''
        negativa = dsc_norm in SITUACOES_NEGATIVAS_RESUMO_DPV
        if negativa:
            vr_desp = -abs(vr_desp)
        elif dsc_norm in SITUACOES_POSITIVAS_RESUMO_DPV:
            vr_desp = abs(vr_desp)

        total_qtd += qtd
        total_despesa += vr_desp
        total_venda += vr_vnd

        resumo.append({
            'classificada': classificada,
            'dsc': l.DSC_SITUACAO if classificada else 'Não classificadas',
            'qtd': qtd,
            'negativa': negativa,
            'vr_despesa_fmt': _fmt_moeda_br(vr_desp),
            'vr_venda_fmt': _fmt_moeda_br(vr_vnd),
        })

    return resumo, total_qtd, _fmt_moeda_br(total_despesa), _fmt_moeda_br(total_venda)


@sumov_bp.route('/consultar-vendas/despesas-pos-venda')
@login_required
def despesas_pos_venda():
    """Página de Despesas Pagas Pós Venda (primeira página: 30 registros)."""
    filtros = _filtros_despesas_pos_venda()

    registros = []
    total_registros = 0
    total_classificadas = 0
    valor_total_num = 0.0
    resumo_situacoes = []  # NOVO
    resumo_total_qtd = 0  # NOVO
    resumo_total_despesa = '0,00'  # NOVO
    resumo_total_venda = '0,00'  # NOVO
    try:
        total_registros, total_classificadas, valor_total_num = _totais_despesas_pos_venda(filtros)
        linhas = _buscar_pagina_despesas_pos_venda(filtros, 0, PAGE_SIZE_DPV)
        registros = [_linha_despesa_para_dict(l) for l in linhas]
        # NOVO: resumo por situação (respeita filtros)
        resumo_situacoes, resumo_total_qtd, resumo_total_despesa, resumo_total_venda = \
            _resumo_situacoes_despesas_pos_venda(filtros)
    except Exception as e:
        import traceback
        traceback.print_exc()
        flash('Erro ao consultar as despesas pós-venda: {}'.format(str(e)), 'danger')
        registros = []

    total_pendentes = total_registros - total_classificadas

    return render_template(
        'sumov/consultar_vendas/despesas_pos_venda.html',
        registros=registros,
        situacoes_acerto=_situacoes_acerto_lista(),
        situacoes_venda=_situacoes_venda_lista(),
        total_registros=total_registros,
        total_classificadas=total_classificadas,
        total_pendentes=total_pendentes,
        valor_total=_fmt_moeda_br(valor_total_num),
        page_size=PAGE_SIZE_DPV,
        tem_mais=(total_registros > PAGE_SIZE_DPV),
        filtros=filtros,
        resumo_situacoes=resumo_situacoes,  # NOVO
        resumo_total_qtd=resumo_total_qtd,  # NOVO
        resumo_total_despesa=resumo_total_despesa,  # NOVO
        resumo_total_venda=resumo_total_venda,
        anos_venda=_anos_venda_lista(),  # NOVO
        itens_servico=_itens_servico_lista(),  # NOVO
    )


@sumov_bp.route('/consultar-vendas/despesas-pos-venda/pagina')
@login_required
def despesas_pos_venda_pagina():
    """Retorna em JSON a próxima página (30 registros) a partir do offset."""
    filtros = _filtros_despesas_pos_venda()

    try:
        offset = int(request.args.get('offset', 0))
    except (TypeError, ValueError):
        offset = 0
    if offset < 0:
        offset = 0

    try:
        linhas = _buscar_pagina_despesas_pos_venda(filtros, offset, PAGE_SIZE_DPV)
        registros = [_linha_despesa_para_dict(l) for l in linhas]
        tem_mais = (len(registros) == PAGE_SIZE_DPV)
        return jsonify({'success': True, 'registros': registros, 'tem_mais': tem_mais})
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao carregar: {}'.format(str(e))}), 500


@sumov_bp.route('/consultar-vendas/despesas-pos-venda/salvar', methods=['POST'])
@login_required
def despesas_pos_venda_salvar():
    """
    Salva/edita/remove a situação de acerto de uma ocorrência na MOV_TB054.
    A OBS é opcional e gravada no mesmo registro para qualquer situação.
    Situação vazia remove a classificação.
    """
    from sqlalchemy import text
    from app.utils.audit import registrar_log

    OBS_MAX = 500                # limite da coluna OBS varchar(500)

    try:
        data = request.get_json(silent=True) or {}
        nr_raw = data.get('nr_ocorrencia')
        id_raw = data.get('id_situacao')
        obs = (data.get('obs') or '').strip()[:OBS_MAX]

        try:
            nr_ocorrencia = int(nr_raw)
        except (TypeError, ValueError):
            return jsonify({'success': False, 'message': 'Número da ocorrência inválido.'}), 400

        # Situação vazia => remover classificação
        limpar = (id_raw is None or str(id_raw).strip() == '')

        if limpar:
            # Remove só a situação. Se a ocorrência tiver comentário ou
            # observação, o registro é mantido (situação fica NULL);
            # sem nenhum texto, o registro é apagado como antes.
            atual = db.session.execute(text("""
                SELECT COMENTARIO, OBS
                FROM [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                WHERE nrOcorrencia = :nr
            """), {'nr': nr_ocorrencia}).fetchone()

            comentario_atual = (atual.COMENTARIO or '').strip() if atual else ''
            obs_atual = (atual.OBS or '').strip() if atual else ''

            if comentario_atual or obs_atual:
                db.session.execute(text("""
                    UPDATE [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                    SET ID_SITUACAO = NULL, DSC_SITUACAO = NULL
                    WHERE nrOcorrencia = :nr
                """), {'nr': nr_ocorrencia})
            else:
                db.session.execute(text("""
                    DELETE FROM [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                    WHERE nrOcorrencia = :nr
                """), {'nr': nr_ocorrencia})
            db.session.commit()
            registrar_log(
                acao='excluir',
                entidade='despesas_pos_venda_situacao',
                entidade_id=nr_ocorrencia,
                descricao='Classificação removida da ocorrência {}'.format(nr_ocorrencia)
            )
            return jsonify({'success': True, 'message': 'Classificação removida.',
                            'id_situacao': None, 'dsc_situacao': None,
                            'obs': obs_atual or None,
                            'comentario': comentario_atual or None})

        try:
            id_situacao = int(id_raw)
        except (TypeError, ValueError):
            return jsonify({'success': False, 'message': 'Situação inválida.'}), 400

        # OBS é opcional e válida para qualquer situação (já truncada em OBS_MAX)

        # Descrição confiável (vem do parâmetro pelo ID)
        dsc_row = db.session.execute(text("""
            SELECT DSC_SITUACAO
            FROM [BDG].[PAR_TB032_SITUACAO_ACERTO_PGTO_POSVENDA]
            WHERE ID_SITUACAO = :id
        """), {'id': id_situacao}).fetchone()

        if not dsc_row:
            return jsonify({'success': False, 'message': 'Situação não encontrada nos parâmetros.'}), 404

        dsc_situacao = dsc_row[0]

        # Upsert por ocorrência (grava também a OBS)
        existe = db.session.execute(text("""
            SELECT COUNT(1)
            FROM [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
            WHERE nrOcorrencia = :nr
        """), {'nr': nr_ocorrencia}).scalar()

        if existe:
            db.session.execute(text("""
                UPDATE [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                SET ID_SITUACAO = :id, DSC_SITUACAO = :dsc, OBS = :obs
                WHERE nrOcorrencia = :nr
            """), {'id': id_situacao, 'dsc': dsc_situacao, 'obs': obs, 'nr': nr_ocorrencia})
            acao = 'editar'
        else:
            db.session.execute(text("""
                INSERT INTO [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                    (nrOcorrencia, ID_SITUACAO, DSC_SITUACAO, OBS)
                VALUES (:nr, :id, :dsc, :obs)
            """), {'nr': nr_ocorrencia, 'id': id_situacao, 'dsc': dsc_situacao, 'obs': obs})
            acao = 'criar'

        db.session.commit()

        registrar_log(
            acao=acao,
            entidade='despesas_pos_venda_situacao',
            entidade_id=nr_ocorrencia,
            descricao='Situação "{}" registrada para a ocorrência {}'.format(dsc_situacao, nr_ocorrencia)
        )

        return jsonify({'success': True, 'message': 'Situação registrada com sucesso.',
                        'id_situacao': id_situacao, 'dsc_situacao': dsc_situacao, 'obs': obs})

    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao salvar: {}'.format(str(e))}), 500


@sumov_bp.route('/consultar-vendas/despesas-pos-venda/comentario', methods=['POST'])
@login_required
def despesas_pos_venda_comentario():
    """
    Grava COMENTARIO e OBS de uma ocorrência na MOV_TB054, independente
    da situação de acerto (não altera ID_SITUACAO / DSC_SITUACAO).
    - Se o registro já existe: atualiza os dois campos.
    - Se não existe: cria o registro sem situação (situação NULL).
    - Se tudo ficar vazio e não houver situação: o registro é apagado.
    """
    from sqlalchemy import text
    from app.utils.audit import registrar_log

    COMENTARIO_MAX = 1000        # limite da coluna COMENTARIO varchar(1000)
    OBS_MAX = 500                # limite da coluna OBS varchar(500)

    try:
        data = request.get_json(silent=True) or {}
        comentario = (data.get('comentario') or '').strip()[:COMENTARIO_MAX]
        obs = (data.get('obs') or '').strip()[:OBS_MAX]

        try:
            nr_ocorrencia = int(data.get('nr_ocorrencia'))
        except (TypeError, ValueError):
            return jsonify({'success': False, 'message': 'Número da ocorrência inválido.'}), 400

        atual = db.session.execute(text("""
            SELECT ID_SITUACAO
            FROM [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
            WHERE nrOcorrencia = :nr
        """), {'nr': nr_ocorrencia}).fetchone()

        params = {'nr': nr_ocorrencia,
                  'comentario': comentario or None,
                  'obs': obs or None}

        if atual is None:
            if not comentario and not obs:
                return jsonify({'success': True, 'message': 'Nada para salvar.',
                                'comentario': None, 'obs': None})
            db.session.execute(text("""
                INSERT INTO [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                    (nrOcorrencia, ID_SITUACAO, DSC_SITUACAO, OBS, COMENTARIO)
                VALUES (:nr, NULL, NULL, :obs, :comentario)
            """), params)
            acao = 'criar'
        elif atual.ID_SITUACAO is None and not comentario and not obs:
            # Sem situação e sem textos: o registro não tem mais utilidade
            db.session.execute(text("""
                DELETE FROM [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                WHERE nrOcorrencia = :nr
            """), {'nr': nr_ocorrencia})
            acao = 'excluir'
        else:
            db.session.execute(text("""
                UPDATE [BDG].[MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA]
                SET COMENTARIO = :comentario, OBS = :obs
                WHERE nrOcorrencia = :nr
            """), params)
            acao = 'editar'

        db.session.commit()

        registrar_log(
            acao=acao,
            entidade='despesas_pos_venda_comentario',
            entidade_id=nr_ocorrencia,
            descricao='Comentário/observação {} na ocorrência {}'.format(
                'removidos' if acao == 'excluir' else 'registrados', nr_ocorrencia)
        )

        return jsonify({'success': True, 'message': 'Comentário salvo com sucesso.',
                        'comentario': comentario or None, 'obs': obs or None})

    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao salvar comentário: {}'.format(str(e))}), 500


# =============================================================================
# ROTAS: MOVIMENTAÇÃO DE IMÓVEL
# =============================================================================

# ---- Helpers de permissão da Movimentação de Imóvel ----

def _empregado_logado():
    """Retorna o Empregado completo do usuário logado (com sgSetor), ou None."""
    usuario = Usuario.query.get(current_user.id)
    return usuario.empregado if usuario else None


def _pode_editar_envio_sumov_geimo():
    """Libera DT_ENVIO_SUMOV_GEIMO: Superintendente da SUMOV, admin ou moderador."""
    if current_user.perfil in ('admin', 'moderador'):
        return True
    cargo = (current_user.cargo or '').upper()
    area = (current_user.area or '').upper()
    return 'SUPERINTENDENTE' in cargo and area == 'SUMOV'


def _liberacao_geimo():
    """
    Situação da liberação provisória dos campos da GEIMO (MOV_TB063).
    Se a consulta falhar, considera NÃO liberado (vale a regra normal).
    """
    try:
        reg = ConfigMovimentacaoImovel.obter_liberacao_geimo()
        return {
            'ativa': bool(reg and (reg.VALOR or '').strip().upper() == 'S'),
            'usuario': (reg.USUARIO_NOME or '') if reg else '',
            'data': reg.DT_UPDATE.strftime('%d/%m/%Y %H:%M') if reg and reg.DT_UPDATE else ''
        }
    except Exception as e:
        db.session.rollback()
        print(f"Erro ao consultar liberação da GEIMO: {repr(e)}")
        return {'ativa': False, 'usuario': '', 'data': ''}


def _pode_editar_geimo():
    """
    Libera do DT_RECEBIMENTO_GEIMO em diante: gerência GEIMO, admin ou moderador.
    Com a liberação provisória ligada (botão no index), libera para todos.
    """
    if current_user.perfil in ('admin', 'moderador'):
        return True
    emp = _empregado_logado()
    if emp and (emp.sgSetor or '').upper() == 'GEIMO':
        return True
    return _liberacao_geimo()['ativa']


def _parse_form_date(valor):
    """Converte 'AAAA-MM-DD' (input date do HTML) em date, ou None."""
    valor = (valor or '').strip()
    if not valor:
        return None
    try:
        return datetime.strptime(valor, '%Y-%m-%d').date()
    except ValueError:
        return None

@sumov_bp.route('/movimentacao-imovel')
@login_required
def movimentacao_imovel():
    """
    Lista os registros de Movimentação de Imóvel, com filtros.
    Fonte: BDDASHBOARDBI.BDG.MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA
    Prazos de permanência (GEIMO e RESALE): BDDASHBOARDBI.BDG.MOV_VW016_GESTAO_SUMOV_PERMANENCIA
    """
    try:
        # ===== Captura dos filtros =====
        filtro_contrato = request.args.get('filtro_contrato', '').strip()
        filtro_acao = request.args.get('filtro_acao', '').strip()
        filtro_status = request.args.get('filtro_status', '').strip()
        filtro_dt_geadi = request.args.get('filtro_dt_geadi', '').strip()
        vazio_dt_geadi = request.args.get('vazio_dt_geadi')  # 'on' quando marcado
        filtro_dt_sumov = request.args.get('filtro_dt_sumov', '').strip()
        vazio_dt_sumov = request.args.get('vazio_dt_sumov')
        filtro_dt_receb = request.args.get('filtro_dt_receb', '').strip()
        vazio_dt_receb = request.args.get('vazio_dt_receb')

        condicoes = []
        params = {}

        # Filtro por contrato (contém)
        if filtro_contrato:
            condicoes.append("T.[NU_CONTRATO] LIKE :contrato")
            params['contrato'] = '%' + filtro_contrato + '%'

        # Filtro por Ação GEIMO (igualdade exata pela descrição)
        if filtro_acao:
            condicoes.append("T.[ACAO_GEIMO] = :acao")
            params['acao'] = filtro_acao

        # Filtro por Status RM: '__VAZIO__' traz os em branco; senão igualdade exata
        if filtro_status == '__VAZIO__':
            condicoes.append("(T.[STATUS_RM] IS NULL OR LTRIM(RTRIM(T.[STATUS_RM])) = '')")
        elif filtro_status:
            condicoes.append("T.[STATUS_RM] = :status")
            params['status'] = filtro_status

        # Filtro DT_ENVIO_GEADI_SUMOV: "somente vazios" tem prioridade sobre a data exata
        if vazio_dt_geadi:
            condicoes.append("T.[DT_ENVIO_GEADI_SUMOV] IS NULL")
        elif filtro_dt_geadi:
            data = _parse_form_date(filtro_dt_geadi)
            if data:
                condicoes.append("CONVERT(date, T.[DT_ENVIO_GEADI_SUMOV]) = :dt_geadi")
                params['dt_geadi'] = data

        # Filtro DT_ENVIO_SUMOV_GEIMO
        if vazio_dt_sumov:
            condicoes.append("T.[DT_ENVIO_SUMOV_GEIMO] IS NULL")
        elif filtro_dt_sumov:
            data = _parse_form_date(filtro_dt_sumov)
            if data:
                condicoes.append("CONVERT(date, T.[DT_ENVIO_SUMOV_GEIMO]) = :dt_sumov")
                params['dt_sumov'] = data

        # Filtro DT_RECEBIMENTO_GEIMO
        if vazio_dt_receb:
            condicoes.append("T.[DT_RECEBIMENTO_GEIMO] IS NULL")
        elif filtro_dt_receb:
            data = _parse_form_date(filtro_dt_receb)
            if data:
                condicoes.append("CONVERT(date, T.[DT_RECEBIMENTO_GEIMO]) = :dt_receb")
                params['dt_receb'] = data

        where_sql = ('WHERE ' + ' AND '.join(condicoes)) if condicoes else ''

        # Prazos: a view é lida UMA vez (agrupada por contrato) e ligada com LEFT JOIN.
        # O LEFT JOIN mantém na lista os contratos que ainda não estão na view (prazo vazio)
        # e o GROUP BY garante que nenhum contrato apareça duplicado.
        sql = text("""
            SELECT
                T.[NU_CONTRATO],
                T.[RESPONSAVEL],
                T.[DT_ENVIO_GEADI_SUMOV],
                T.[ACAO_GEIMO],
                T.[DT_ACAO_GEIMO],
                T.[OBS_GEIMO],
                T.[STATUS_RM],
                T.[DT_ENVIO_RESALE],
                P.[TEMPO_PERM_GEIMO],
                P.[TEMPO_PERM_RESALE]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA] T
            LEFT JOIN (
                SELECT
                    V.[NU_CONTRATO],
                    MAX(TRY_CAST(V.[TEMPO_PERM_GEIMO] AS FLOAT)) AS [TEMPO_PERM_GEIMO],
                    MAX(TRY_CAST(V.[TEMPO_PERM_RESALE] AS FLOAT)) AS [TEMPO_PERM_RESALE]
                FROM [BDDASHBOARDBI].[BDG].[MOV_VW016_GESTAO_SUMOV_PERMANENCIA] V
                GROUP BY V.[NU_CONTRATO]
            ) P ON P.[NU_CONTRATO] = T.[NU_CONTRATO]
            """ + where_sql + """
            ORDER BY T.[DT_ENVIO_GEADI_SUMOV] DESC, T.[NU_CONTRATO]
        """)
        resultado = db.session.execute(sql, params).fetchall()

        registros = []
        for r in resultado:
            prazo_geimo = _perm_numero(r[8])
            prazo_resale = _perm_numero(r[9])
            registros.append({
                'nu_contrato': r[0],
                'responsavel': r[1] or '',
                'dt_envio_geadi_sumov': r[2].strftime('%d/%m/%Y') if r[2] else '',
                'acao_geimo': r[3] or '',
                'dt_acao_geimo': r[4].strftime('%d/%m/%Y') if r[4] else '',
                'obs_geimo': r[5] or '',
                'status_rm': r[6] or '',
                'dt_envio_resale': r[7].strftime('%d/%m/%Y') if r[7] else '',
                # Prazos em dias (inteiro) e a conversão em meses
                'prazo_geimo_dias': _perm_fmt(prazo_geimo, 0) if prazo_geimo is not None else '',
                'prazo_geimo_meses': _perm_fmt(_perm_meses(prazo_geimo)) if prazo_geimo is not None else '',
                'prazo_resale_dias': _perm_fmt(prazo_resale, 0) if prazo_resale is not None else '',
                'prazo_resale_meses': _perm_fmt(_perm_meses(prazo_resale)) if prazo_resale is not None else '',
            })

        # Lista de ações para o filtro (MOV_TB057)
        sql_acoes = text("""
            SELECT [ID_TIPO_ACAO], [DSC_TIPO_ACAO]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB057_TIPO_ACAO_GEIMO]
            ORDER BY [DSC_TIPO_ACAO]
        """)
        acoes = [a[1] for a in db.session.execute(sql_acoes).fetchall() if a[1]]

        # Lista de status para o filtro — dependente da Ação GEIMO selecionada.
        # Se há ação escolhida, só traz os status que existem em registros daquela ação.
        if filtro_acao:
            sql_status = text("""
                SELECT DISTINCT [STATUS_RM]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
                WHERE [ACAO_GEIMO] = :acao
                  AND [STATUS_RM] IS NOT NULL AND LTRIM(RTRIM([STATUS_RM])) <> ''
                ORDER BY [STATUS_RM]
            """)
            status_lista = [s[0] for s in db.session.execute(sql_status, {'acao': filtro_acao}).fetchall()]
        else:
            sql_status = text("""
                SELECT DISTINCT [STATUS_RM]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
                WHERE [STATUS_RM] IS NOT NULL AND LTRIM(RTRIM([STATUS_RM])) <> ''
                ORDER BY [STATUS_RM]
            """)
            status_lista = [s[0] for s in db.session.execute(sql_status).fetchall()]

        # Botão de liberação provisória da GEIMO: só para admin e moderador
        pode_liberar_geimo = current_user.perfil in ('admin', 'moderador')
        liberacao_geimo = _liberacao_geimo() if pode_liberar_geimo else None

        return render_template('sumov/movimentacao_imovel/index.html',
                               pode_liberar_geimo=pode_liberar_geimo,
                               liberacao_geimo=liberacao_geimo,
                               registros=registros,
                               acoes=acoes,
                               status_lista=status_lista,
                               filtro_contrato=filtro_contrato,
                               filtro_acao=filtro_acao,
                               filtro_status=filtro_status,
                               filtro_dt_geadi=filtro_dt_geadi,
                               vazio_dt_geadi=bool(vazio_dt_geadi),
                               filtro_dt_sumov=filtro_dt_sumov,
                               vazio_dt_sumov=bool(vazio_dt_sumov),
                               filtro_dt_receb=filtro_dt_receb,
                               vazio_dt_receb=bool(vazio_dt_receb))

    except Exception as e:
        flash(f'Erro ao carregar movimentações de imóvel: {str(e)}', 'danger')
        return redirect(url_for('sumov.index'))


@sumov_bp.route('/movimentacao-imovel/liberacao-geimo', methods=['POST'])
@login_required
def movimentacao_imovel_liberacao_geimo():
    """
    Liga/desliga a liberação provisória dos campos da GEIMO para todos os usuários.
    Somente admin e moderador. O formulário envia a situação desejada
    ('liberar' ou 'bloquear'), então um clique repetido não inverte o resultado.
    """
    if current_user.perfil not in ('admin', 'moderador'):
        flash('Somente administrador ou moderador pode alterar esta liberação.', 'danger')
        return redirect(url_for('sumov.movimentacao_imovel'))

    situacao = request.form.get('situacao', '').strip()
    if situacao not in ('liberar', 'bloquear'):
        flash('Situação de liberação inválida.', 'warning')
        return redirect(url_for('sumov.movimentacao_imovel'))

    liberar = situacao == 'liberar'
    try:
        anterior = _liberacao_geimo()['ativa']
        ConfigMovimentacaoImovel.salvar_liberacao_geimo(
            liberar, current_user.id, current_user.nome)

        registrar_log(
            acao='editar',
            entidade='config_movimentacao_imovel',
            entidade_id=None,
            descricao=('Liberação provisória dos campos GEIMO ativada' if liberar
                       else 'Liberação provisória dos campos GEIMO encerrada'),
            dados_antigos={'liberado': anterior},
            dados_novos={'liberado': liberar}
        )

        if liberar:
            flash('Campos da GEIMO liberados provisoriamente para todos os usuários.', 'success')
        else:
            flash('Liberação encerrada: os campos da GEIMO voltaram à regra normal.', 'success')

    except Exception as e:
        db.session.rollback()
        flash(f'Erro ao alterar a liberação: {str(e)}', 'danger')

    return redirect(url_for('sumov.movimentacao_imovel'))


@sumov_bp.route('/movimentacao-imovel/verificar-contrato', methods=['POST'])
@login_required
def movimentacao_imovel_verificar_contrato():
    """
    Verifica (via AJAX) se o contrato existe em HAB_TB001_CONTRATO (coluna NR_CONTRATO).
    Usado enquanto o usuário digita o número do contrato na tela de inclusão.
    """
    try:
        data = request.get_json(silent=True) or {}
        contrato = str(data.get('contrato', '')).strip()

        if not contrato:
            return jsonify({'existe': False, 'message': 'Informe o número do contrato.'})

        sql = text("""
            SELECT TOP 1 1
            FROM [BDDASHBOARDBI].[BDG].[HAB_TB001_CONTRATO]
            WHERE [NR_CONTRATO] = :contrato
        """)
        achou = db.session.execute(sql, {'contrato': contrato}).fetchone()

        if achou:
            return jsonify({'existe': True, 'message': 'Contrato encontrado.'})
        return jsonify({'existe': False, 'message': 'Contrato não existente'})

    except Exception as e:
        return jsonify({'existe': False, 'message': f'Erro na verificação: {str(e)}'}), 500


@sumov_bp.route('/movimentacao-imovel/nova', methods=['GET', 'POST'])
@login_required
def movimentacao_imovel_nova():
    """
    Inclusão de um novo registro de Movimentação de Imóvel.
    - Valida a existência do contrato em HAB_TB001_CONTRATO.
    - Preenche DT_ENVIO_GEADI_SUMOV com a data do dia.
    - DT_ENVIO_SUMOV_GEIMO e DT_RECEBIMENTO_GEIMO recebem automaticamente
      a mesma data de DT_ENVIO_GEADI_SUMOV.
    - Preenche STATUS_RM automaticamente a partir de MOV_VW013_IMOVEIS_STATUS_RM
      (ou 'Sem Status' quando o contrato não é encontrado na view).
    """
    if request.method == 'POST':
        try:
            nu_contrato = request.form.get('nu_contrato', '').strip()
            responsavel = request.form.get('responsavel', '').strip()

            # Validações dos campos obrigatórios
            if not nu_contrato:
                flash('Por favor, informe o número do contrato.', 'danger')
                return redirect(url_for('sumov.movimentacao_imovel_nova'))

            if not responsavel:
                flash('Por favor, selecione o responsável.', 'danger')
                return redirect(url_for('sumov.movimentacao_imovel_nova'))

            # Revalidação no servidor: o contrato precisa existir em HAB_TB001_CONTRATO
            sql_contrato = text("""
                SELECT TOP 1 1
                FROM [BDDASHBOARDBI].[BDG].[HAB_TB001_CONTRATO]
                WHERE [NR_CONTRATO] = :contrato
            """)
            existe_contrato = db.session.execute(
                sql_contrato, {'contrato': nu_contrato}
            ).fetchone()

            if not existe_contrato:
                flash('Contrato não existente', 'danger')
                return redirect(url_for('sumov.movimentacao_imovel_nova'))

            # STATUS_RM automático: busca o status do imóvel pela view
            sql_status = text("""
                SELECT TOP 1 [DSC_STATUS_IMOVEL]
                FROM [BDDASHBOARDBI].[BDG].[MOV_VW013_IMOVEIS_STATUS_RM]
                WHERE [NR_CONTRATO] = :contrato
            """)
            row_status = db.session.execute(
                sql_status, {'contrato': nu_contrato}
            ).fetchone()

            if row_status and row_status[0]:
                status_rm = row_status[0]
            else:
                status_rm = 'Sem Status'

            # Data de envio GEADI -> SUMOV = data do dia da inclusão.
            # SUMOV -> GEIMO e Recebimento GEIMO recebem a mesma data (automático).
            dt_envio_geadi_sumov = datetime.now().date()

            sql_insert = text("""
                INSERT INTO [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
                    ([NU_CONTRATO], [RESPONSAVEL], [DT_ENVIO_GEADI_SUMOV],
                     [DT_ENVIO_SUMOV_GEIMO], [DT_RECEBIMENTO_GEIMO], [STATUS_RM])
                VALUES
                    (:nu_contrato, :responsavel, :dt_envio,
                     :dt_envio, :dt_envio, :status_rm)
            """)
            db.session.execute(sql_insert, {
                'nu_contrato': nu_contrato,
                'responsavel': responsavel,
                'dt_envio': dt_envio_geadi_sumov,
                'status_rm': status_rm
            })
            db.session.commit()

            # Log de auditoria
            registrar_log(
                acao='criar',
                entidade='movimentacao_imovel',
                entidade_id=nu_contrato,
                descricao=(
                    f'Inclusão de movimentação de imóvel - Contrato {nu_contrato}, '
                    f'Responsável {responsavel}, Status RM: {status_rm}'
                )
            )

            flash('Movimentação de imóvel incluída com sucesso!', 'success')
            return redirect(url_for('sumov.movimentacao_imovel'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao incluir movimentação: {str(e)}', 'danger')
            return redirect(url_for('sumov.movimentacao_imovel_nova'))

    # GET - Carrega a lista de responsáveis (empregados ativos da GEADI)
    empregados_geadi = Empregado.query.filter(
        Empregado.sgSetor == 'GEADI',
        Empregado.fkStatus == 1  # Apenas ativos
    ).order_by(Empregado.nmPessoa).all()

    # Formata: só o primeiro nome, primeira letra maiúscula e o resto minúsculo.
    # Remove duplicados e ordena.
    responsaveis = set()
    for emp in empregados_geadi:
        if emp.nmPessoa and emp.nmPessoa.strip():
            primeiro_nome = emp.nmPessoa.strip().split()[0].capitalize()
            responsaveis.add(primeiro_nome)
    lista_responsaveis = sorted(responsaveis)

    return render_template('sumov/movimentacao_imovel/nova.html',
                           lista_responsaveis=lista_responsaveis)

@sumov_bp.route('/movimentacao-imovel/editar/<nu_contrato>', methods=['GET', 'POST'])
@login_required
def movimentacao_imovel_editar(nu_contrato):
    """
    Edição de um registro de Movimentação de Imóvel, respeitando as permissões:
    - DT_ENVIO_SUMOV_GEIMO e DT_RECEBIMENTO_GEIMO: automáticas, sempre iguais
      a DT_ENVIO_GEADI_SUMOV (não editáveis no formulário).
    - ACAO_GEIMO, OBS_GEIMO, DT_ENVIO_RESALE: gerência GEIMO / admin / moderador
      (ou todos, enquanto a liberação provisória estiver ligada).
    - DT_ACAO_GEIMO: automática (data de hoje quando a ação muda).
    - ID_TIPO_ACAO = 4: zera (NULL) as três datas do fluxo.
    """
    pode_geimo = _pode_editar_geimo()

    # Busca o registro atual
    sql_busca = text("""
        SELECT
            [NU_CONTRATO], [RESPONSAVEL], [DT_ENVIO_GEADI_SUMOV],
            [DT_ENVIO_SUMOV_GEIMO], [DT_RECEBIMENTO_GEIMO], [ACAO_GEIMO],
            [DT_ACAO_GEIMO], [OBS_GEIMO], [STATUS_RM], [DT_ENVIO_RESALE]
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
        WHERE [NU_CONTRATO] = :c
    """)
    row = db.session.execute(sql_busca, {'c': nu_contrato}).fetchone()

    if not row:
        flash('Registro de movimentação não encontrado.', 'warning')
        return redirect(url_for('sumov.movimentacao_imovel'))

    if request.method == 'POST':
        try:
            # Valores atuais (base): só serão trocados se o perfil permitir
            novo_dt_geadi = row[2]
            novo_acao = row[5]
            novo_dt_acao = row[6]
            novo_obs = row[7]
            novo_dt_resale = row[9]

            acao_id = request.form.get('acao_id', '').strip()

            # ===== Campos liberados para GEIMO / admin / moderador =====
            if pode_geimo:
                novo_obs = (request.form.get('obs_geimo', '').strip() or None)
                novo_dt_resale = _parse_form_date(request.form.get('dt_envio_resale'))

                if acao_id:
                    # Busca a descrição da ação escolhida
                    sql_acao = text("""
                        SELECT TOP 1 [DSC_TIPO_ACAO]
                        FROM [BDDASHBOARDBI].[BDG].[MOV_TB057_TIPO_ACAO_GEIMO]
                        WHERE [ID_TIPO_ACAO] = :id
                    """)
                    acao_desc_row = db.session.execute(sql_acao, {'id': acao_id}).fetchone()
                    acao_desc = acao_desc_row[0] if acao_desc_row else None

                    # DT_ACAO_GEIMO recebe a data de hoje quando a ação muda
                    if acao_desc and acao_desc != row[5]:
                        novo_acao = acao_desc
                        novo_dt_acao = datetime.now().date()
                    elif acao_desc:
                        novo_acao = acao_desc

                    # Regra ID_TIPO_ACAO = 4: zera as datas do fluxo
                    try:
                        if int(acao_id) == 4:
                            novo_dt_geadi = None
                    except ValueError:
                        pass

            # ===== Datas automáticas =====
            # SUMOV -> GEIMO e Recebimento GEIMO sempre espelham o Envio GEADI/SUMOV.
            # Se a regra da ação 4 zerou o GEADI, as duas também ficam NULL.
            novo_dt_sumov = novo_dt_geadi
            novo_dt_receb = novo_dt_geadi

            # ===== UPDATE =====
            sql_update = text("""
                UPDATE [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
                SET
                    [DT_ENVIO_GEADI_SUMOV] = :dt_geadi,
                    [DT_ENVIO_SUMOV_GEIMO] = :dt_sumov,
                    [DT_RECEBIMENTO_GEIMO] = :dt_receb,
                    [ACAO_GEIMO] = :acao,
                    [DT_ACAO_GEIMO] = :dt_acao,
                    [OBS_GEIMO] = :obs,
                    [DT_ENVIO_RESALE] = :dt_resale
                WHERE [NU_CONTRATO] = :c
            """)
            db.session.execute(sql_update, {
                'dt_geadi': novo_dt_geadi,
                'dt_sumov': novo_dt_sumov,
                'dt_receb': novo_dt_receb,
                'acao': novo_acao,
                'dt_acao': novo_dt_acao,
                'obs': novo_obs,
                'dt_resale': novo_dt_resale,
                'c': nu_contrato
            })
            db.session.commit()

            registrar_log(
                acao='editar',
                entidade='movimentacao_imovel',
                entidade_id=nu_contrato,
                descricao=f'Edição de movimentação de imóvel - Contrato {nu_contrato}'
            )

            flash('Movimentação atualizada com sucesso!', 'success')
            return redirect(url_for('sumov.movimentacao_imovel'))

        except Exception as e:
            db.session.rollback()
            flash(f'Erro ao atualizar movimentação: {str(e)}', 'danger')
            return redirect(url_for('sumov.movimentacao_imovel_editar', nu_contrato=nu_contrato))

    # ===== GET: prepara dados para o formulário =====
    reg = {
        'nu_contrato': row[0],
        'responsavel': row[1] or '',
        'status_rm': row[8] or '',
        'dt_envio_geadi_sumov_fmt': row[2].strftime('%d/%m/%Y') if row[2] else '',
        'dt_recebimento_geimo_fmt': row[4].strftime('%d/%m/%Y') if row[4] else '',
        'acao_geimo': row[5] or '',
        'dt_acao_geimo_fmt': row[6].strftime('%d/%m/%Y') if row[6] else '',
        'obs_geimo': row[7] or '',
        'dt_envio_resale_iso': row[9].strftime('%Y-%m-%d') if row[9] else '',
        'dt_envio_resale_fmt': row[9].strftime('%d/%m/%Y') if row[9] else '',
    }

    # Lista de ações (MOV_TB057)
    sql_acoes = text("""
        SELECT [ID_TIPO_ACAO], [DSC_TIPO_ACAO]
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB057_TIPO_ACAO_GEIMO]
        ORDER BY [DSC_TIPO_ACAO]
    """)
    acoes = [{'id': a[0], 'dsc': a[1]} for a in db.session.execute(sql_acoes).fetchall()]

    return render_template('sumov/movimentacao_imovel/editar.html',
                           reg=reg,
                           acoes=acoes,
                           pode_geimo=pode_geimo)


@sumov_bp.route('/movimentacao-imovel/status-por-acao')
@login_required
def movimentacao_imovel_status_por_acao():
    """
    Retorna (JSON) os valores distintos de STATUS_RM associados a uma Ação GEIMO,
    para alimentar dinamicamente o dropdown de Status RM.
    Sem ação informada, retorna todos os status.
    """
    try:
        acao = request.args.get('acao', '').strip()

        if acao:
            sql = text("""
                SELECT DISTINCT [STATUS_RM]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
                WHERE [ACAO_GEIMO] = :acao
                  AND [STATUS_RM] IS NOT NULL
                  AND LTRIM(RTRIM([STATUS_RM])) <> ''
                ORDER BY [STATUS_RM]
            """)
            resultado = db.session.execute(sql, {'acao': acao}).fetchall()
        else:
            sql = text("""
                SELECT DISTINCT [STATUS_RM]
                FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
                WHERE [STATUS_RM] IS NOT NULL
                  AND LTRIM(RTRIM([STATUS_RM])) <> ''
                ORDER BY [STATUS_RM]
            """)
            resultado = db.session.execute(sql).fetchall()

        status = [r[0] for r in resultado]
        return jsonify({'status': status})

    except Exception as e:
        return jsonify({'status': [], 'erro': str(e)}), 500

@sumov_bp.route('/movimentacao-imovel/exportar')
@login_required
def movimentacao_imovel_exportar():
    """
    Exporta a lista de Movimentação de Imóvel para Excel (.xlsx) estilizado,
    respeitando os mesmos filtros da tela.
    Compatível com Python 3.9 e 3.12.
    """
    try:
        import io
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter

        # ===== Mesmos filtros da listagem =====
        filtro_contrato = request.args.get('filtro_contrato', '').strip()
        filtro_acao = request.args.get('filtro_acao', '').strip()
        filtro_status = request.args.get('filtro_status', '').strip()
        filtro_dt_geadi = request.args.get('filtro_dt_geadi', '').strip()
        vazio_dt_geadi = request.args.get('vazio_dt_geadi')
        filtro_dt_sumov = request.args.get('filtro_dt_sumov', '').strip()
        vazio_dt_sumov = request.args.get('vazio_dt_sumov')
        filtro_dt_receb = request.args.get('filtro_dt_receb', '').strip()
        vazio_dt_receb = request.args.get('vazio_dt_receb')

        condicoes = []
        params = {}

        if filtro_contrato:
            condicoes.append("[NU_CONTRATO] LIKE :contrato")
            params['contrato'] = '%' + filtro_contrato + '%'
        if filtro_acao:
            condicoes.append("[ACAO_GEIMO] = :acao")
            params['acao'] = filtro_acao
        if filtro_status == '__VAZIO__':
            condicoes.append("([STATUS_RM] IS NULL OR LTRIM(RTRIM([STATUS_RM])) = '')")
        elif filtro_status:
            condicoes.append("[STATUS_RM] = :status")
            params['status'] = filtro_status
        if vazio_dt_geadi:
            condicoes.append("[DT_ENVIO_GEADI_SUMOV] IS NULL")
        elif filtro_dt_geadi:
            data = _parse_form_date(filtro_dt_geadi)
            if data:
                condicoes.append("CONVERT(date, [DT_ENVIO_GEADI_SUMOV]) = :dt_geadi")
                params['dt_geadi'] = data
        if vazio_dt_sumov:
            condicoes.append("[DT_ENVIO_SUMOV_GEIMO] IS NULL")
        elif filtro_dt_sumov:
            data = _parse_form_date(filtro_dt_sumov)
            if data:
                condicoes.append("CONVERT(date, [DT_ENVIO_SUMOV_GEIMO]) = :dt_sumov")
                params['dt_sumov'] = data
        if vazio_dt_receb:
            condicoes.append("[DT_RECEBIMENTO_GEIMO] IS NULL")
        elif filtro_dt_receb:
            data = _parse_form_date(filtro_dt_receb)
            if data:
                condicoes.append("CONVERT(date, [DT_RECEBIMENTO_GEIMO]) = :dt_receb")
                params['dt_receb'] = data

        where_sql = ('WHERE ' + ' AND '.join(condicoes)) if condicoes else ''

        sql = text("""
            SELECT
                [NU_CONTRATO], [RESPONSAVEL], [DT_ENVIO_GEADI_SUMOV],
                [DT_ENVIO_SUMOV_GEIMO], [DT_RECEBIMENTO_GEIMO], [ACAO_GEIMO],
                [DT_ACAO_GEIMO], [OBS_GEIMO], [STATUS_RM], [DT_ENVIO_RESALE]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
            """ + where_sql + """
            ORDER BY [DT_ENVIO_GEADI_SUMOV] DESC, [NU_CONTRATO]
        """)
        linhas = db.session.execute(sql, params).fetchall()

        # ===== Monta o Excel =====
        wb = Workbook()
        ws = wb.active
        ws.title = 'Movimentação de Imóvel'
        ws.sheet_view.showGridLines = False

        # Paleta do portal
        AZUL = '4E73DF'
        AZUL_ESC = '224ABE'
        LAVANDA = 'EDE7F6'
        ROXO = '4B258A'
        ZEBRA = 'F5F7FF'
        BORDA = 'D9D9D9'
        AMBAR = 'FFF3CD'   # destaque status vazio / SEM STATUS
        VERDE = 'E8F5E9'   # destaque status preenchido

        thin = Side(style='thin', color=BORDA)
        box = Border(left=thin, right=thin, top=thin, bottom=thin)

        colunas = [
            'Nº Contrato', 'Responsável', 'Envio GEADI/SUMOV', 'Envio SUMOV/GEIMO',
            'Recebimento GEIMO', 'Ação GEIMO', 'Data Ação GEIMO', 'Obs. GEIMO',
            'Status RM', 'Envio RESALE'
        ]
        larguras = [16, 18, 18, 18, 18, 28, 16, 40, 22, 16]
        for i, w in enumerate(larguras, 1):
            ws.column_dimensions[get_column_letter(i)].width = w

        ult_col = len(colunas)
        ult_col_letra = get_column_letter(ult_col)

        # Título
        ws.merge_cells('A1:%s1' % ult_col_letra)
        c = ws['A1']
        c.value = 'Movimentação de Imóvel — SUMOV'
        c.font = Font(name='Arial', size=15, bold=True, color='FFFFFF')
        c.fill = PatternFill('solid', fgColor=AZUL_ESC)
        c.alignment = Alignment(horizontal='left', vertical='center', indent=1)
        ws.row_dimensions[1].height = 30

        # Subtítulo (contexto + data de geração)
        ws.merge_cells('A2:%s2' % ult_col_letra)
        c = ws['A2']
        c.value = '%d registro(s)   ·   Gerado em %s' % (
            len(linhas), datetime.now().strftime('%d/%m/%Y %H:%M'))
        c.font = Font(name='Arial', size=10, italic=True, color=ROXO)
        c.fill = PatternFill('solid', fgColor=LAVANDA)
        c.alignment = Alignment(horizontal='left', vertical='center', indent=1)
        ws.row_dimensions[2].height = 20

        # Cabeçalho (linha 4)
        hdr = 4
        for j, titulo in enumerate(colunas, 1):
            cell = ws.cell(row=hdr, column=j, value=titulo)
            cell.font = Font(name='Arial', size=10, bold=True, color='FFFFFF')
            cell.fill = PatternFill('solid', fgColor=AZUL)
            cell.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)
            cell.border = box
        ws.row_dimensions[hdr].height = 24

        def fmt_data(valor):
            return valor.strftime('%d/%m/%Y') if valor else ''

        # Dados
        linha_atual = hdr + 1
        for idx, r in enumerate(linhas):
            valores = [
                r[0],                 # Nº Contrato
                r[1] or '',           # Responsável
                fmt_data(r[2]),       # Envio GEADI/SUMOV
                fmt_data(r[3]),       # Envio SUMOV/GEIMO
                fmt_data(r[4]),       # Recebimento GEIMO
                r[5] or '',           # Ação GEIMO
                fmt_data(r[6]),       # Data Ação GEIMO
                r[7] or '',           # Obs. GEIMO
                r[8] or '',           # Status RM
                fmt_data(r[9]),       # Envio RESALE
            ]

            fill_zebra = PatternFill('solid', fgColor=ZEBRA) if (idx % 2 == 1) else None

            for j, val in enumerate(valores, 1):
                cell = ws.cell(row=linha_atual, column=j, value=val)
                cell.border = box
                cell.font = Font(name='Arial', size=10)

                if j == 1:  # contrato em negrito
                    cell.font = Font(name='Arial', size=10, bold=True)

                # Centraliza contrato e todas as datas
                if j in (1, 3, 4, 5, 7, 10):
                    cell.alignment = Alignment(horizontal='center', vertical='center')
                else:
                    cell.alignment = Alignment(horizontal='left', vertical='center',
                                               wrap_text=(j == 8), indent=1)

                # Zebra padrão
                if fill_zebra:
                    cell.fill = fill_zebra

                # Destaque da coluna Status RM
                if j == 9:
                    texto = (val or '').strip().upper()
                    if texto == 'SEM STATUS' or texto == '':
                        cell.fill = PatternFill('solid', fgColor=AMBAR)
                    else:
                        cell.fill = PatternFill('solid', fgColor=VERDE)

            ws.row_dimensions[linha_atual].height = 18
            linha_atual += 1

        # Autofiltro e congelamento
        ws.auto_filter.ref = 'A%d:%s%d' % (hdr, ult_col_letra, max(linha_atual - 1, hdr))
        ws.freeze_panes = 'A%d' % (hdr + 1)

        # Rodapé com total
        rod = linha_atual + 1
        ws.merge_cells('A%d:%s%d' % (rod, ult_col_letra, rod))
        cell = ws.cell(row=rod, column=1, value='Total de registros: %d' % len(linhas))
        cell.font = Font(name='Arial', size=10, bold=True, color=ROXO)
        cell.alignment = Alignment(horizontal='right', indent=1)

        # ===== Gera e envia =====
        buffer = io.BytesIO()
        wb.save(buffer)
        buffer.seek(0)

        registrar_log(
            acao='exportar',
            entidade='movimentacao_imovel',
            entidade_id=None,
            descricao='Exportação Excel de Movimentação de Imóvel - %d registros' % len(linhas)
        )

        nome_arquivo = 'movimentacao_imovel_%s.xlsx' % datetime.now().strftime('%Y%m%d_%H%M%S')
        return send_file(
            buffer,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            as_attachment=True,
            download_name=nome_arquivo
        )

    except Exception as e:
        flash('Erro ao exportar Excel: %s' % str(e), 'danger')
        return redirect(url_for('sumov.movimentacao_imovel'))

# =============================================================================
# ROTAS: MOVIMENTAÇÃO DE IMÓVEL - RESPONSÁVEL COBRANÇA (TEMPO DE PERMANÊNCIA)
# Fonte: BDDASHBOARDBI.BDG.MOV_VW016_GESTAO_SUMOV_PERMANENCIA
# =============================================================================

# Conversão de dias para meses (mês comercial de 30 dias)
PERM_DIAS_POR_MES = 30

# Áreas ocultas temporariamente no painel geral (o cálculo continua sendo feito
# e a análise avançada continua mostrando tudo). Para voltar a exibir, esvazie a tupla.
PERM_OCULTAS_PAINEL_GERAL = ('GEADI',)

# Regras de cálculo de cada permanência (exibidas nas telas do Responsável Cobrança)
PERM_REGRAS_CALCULO = {
    'GEADI': {
        'inicio': 'Arrematação do imóvel',
        'fim': 'Entrega à GEIMO',
        'regra': 'Calculado entre a data da arrematação do imóvel até a data da entrega à GEIMO.',
    },
    'GEIMO': {
        'inicio': 'Entrega pela GEADI',
        'fim': 'Disponibilização para a venda',
        'regra': 'Calculado entre a entrega pela GEADI e a data da disponibilização para a venda.',
    },
    'RESALE': {
        'inicio': 'Entrega pela GEIMO',
        'fim': 'Data da venda',
        'regra': 'Calculado entre a data da entrega pela GEIMO e a data da venda.',
    },
}

PERM_OBS_DEVOLUCAO = (
    'O imóvel devolvido para a GEADI volta a contar o prazo de permanência na GEADI, '
    'não interferindo no prazo da GEIMO.'
)


def _perm_eh_admin_ou_moderador():
    """Libera a análise avançada apenas para admin e moderador."""
    return current_user.perfil in ('admin', 'moderador')


def _perm_fmt(valor, casas=1):
    """Formata número no padrão brasileiro (1.234,5). None vira '-'."""
    if valor is None:
        return '-'
    texto = '{:,.{c}f}'.format(float(valor), c=casas)
    return texto.replace(',', 'X').replace('.', ',').replace('X', '.')


def _perm_meses(dias):
    """Converte dias em meses (dias / PERM_DIAS_POR_MES). None continua None."""
    if dias is None:
        return None
    return float(dias) / PERM_DIAS_POR_MES


def _perm_numero(valor):
    """Converte o valor vindo da view em float, ou None se vazio/inválido."""
    if valor is None:
        return None
    try:
        return float(valor)
    except (TypeError, ValueError):
        return None


def _perm_bloco_media(media_dias, qtd):
    """Monta o dicionário padrão (dias, meses e textos formatados) de uma média."""
    media_meses = _perm_meses(media_dias)
    return {
        'dias': round(media_dias, 2) if media_dias is not None else None,
        'meses': round(media_meses, 2) if media_meses is not None else None,
        'dias_fmt': _perm_fmt(media_dias),
        'meses_fmt': _perm_fmt(media_meses),
        'qtd': int(qtd or 0),
    }


def _perm_medias_gerais(responsavel=None):
    """
    Médias gerais de permanência (GEADI, GEIMO e RESALE) direto no SQL Server.
    AVG ignora NULL: contrato sem tempo registrado não entra na média.
    TRY_CAST protege contra valores não numéricos na view.
    """
    where_sql = ''
    params = {}
    if responsavel:
        where_sql = 'WHERE [RESPONSAVEL] = :resp'
        params['resp'] = responsavel

    sql = text("""
        SELECT
            COUNT(*),
            AVG(TRY_CAST([TEMPO_PERM_GEADI] AS FLOAT)),
            COUNT(TRY_CAST([TEMPO_PERM_GEADI] AS FLOAT)),
            AVG(TRY_CAST([TEMPO_PERM_GEIMO] AS FLOAT)),
            COUNT(TRY_CAST([TEMPO_PERM_GEIMO] AS FLOAT)),
            AVG(TRY_CAST([TEMPO_PERM_RESALE] AS FLOAT)),
            COUNT(TRY_CAST([TEMPO_PERM_RESALE] AS FLOAT))
        FROM [BDDASHBOARDBI].[BDG].[MOV_VW016_GESTAO_SUMOV_PERMANENCIA]
        """ + where_sql)
    r = db.session.execute(sql, params).fetchone()

    return {
        'total_contratos': int(r[0] or 0),
        'geadi': _perm_bloco_media(_perm_numero(r[1]), r[2]),
        'geimo': _perm_bloco_media(_perm_numero(r[3]), r[4]),
        'resale': _perm_bloco_media(_perm_numero(r[5]), r[6]),
    }


def _perm_ler_view(filtro_acao='', filtro_status=''):
    """
    Lê a view de permanência UMA única vez (a view é pesada: cada leitura recalcula tudo).
    A Ação GEIMO e o Status RM vêm da MOV_TB056 (OUTER APPLY + TOP 1 para nunca duplicar contrato).
    Filtros opcionais:
      - filtro_acao: igualdade exata com ACAO_GEIMO
      - filtro_status: igualdade exata com STATUS_RM; '__VAZIO__' traz os em branco
    Retorna lista de tuplas:
      (nu_contrato, responsavel, dias_geadi, dias_geimo, dias_resale, acao_geimo, status_rm)
    """
    condicoes = []
    params = {}

    if filtro_acao:
        condicoes.append("M.[ACAO_GEIMO] = :acao")
        params['acao'] = filtro_acao

    if filtro_status == '__VAZIO__':
        condicoes.append("(M.[STATUS_RM] IS NULL OR LTRIM(RTRIM(M.[STATUS_RM])) = '')")
    elif filtro_status:
        condicoes.append("M.[STATUS_RM] = :status")
        params['status'] = filtro_status

    where_sql = ('WHERE ' + ' AND '.join(condicoes)) if condicoes else ''

    sql = text("""
        SELECT
            V.[NU_CONTRATO],
            V.[RESPONSAVEL],
            TRY_CAST(V.[TEMPO_PERM_GEADI] AS FLOAT),
            TRY_CAST(V.[TEMPO_PERM_GEIMO] AS FLOAT),
            TRY_CAST(V.[TEMPO_PERM_RESALE] AS FLOAT),
            M.[ACAO_GEIMO],
            M.[STATUS_RM]
        FROM [BDDASHBOARDBI].[BDG].[MOV_VW016_GESTAO_SUMOV_PERMANENCIA] V
        OUTER APPLY (
            SELECT TOP 1 T.[ACAO_GEIMO], T.[STATUS_RM]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA] T
            WHERE T.[NU_CONTRATO] = V.[NU_CONTRATO]
        ) M
        """ + where_sql)
    return [
        (r[0], r[1], _perm_numero(r[2]), _perm_numero(r[3]), _perm_numero(r[4]), r[5], r[6])
        for r in db.session.execute(sql, params).fetchall()
    ]


def _perm_filtros_acao_status():
    """Lê os filtros de Ação GEIMO e Status RM da URL."""
    return (
        request.args.get('filtro_acao', '').strip(),
        request.args.get('filtro_status', '').strip()
    )


def _perm_listas_acao_status(filtro_acao=''):
    """
    Opções dos filtros (mesma regra da tela de Movimentação de Imóvel):
    - Ações: MOV_TB057_TIPO_ACAO_GEIMO
    - Status RM: valores da MOV_TB056; se há ação escolhida, só os status daquela ação
    """
    sql_acoes = text("""
        SELECT [DSC_TIPO_ACAO]
        FROM [BDDASHBOARDBI].[BDG].[MOV_TB057_TIPO_ACAO_GEIMO]
        ORDER BY [DSC_TIPO_ACAO]
    """)
    acoes = [a[0] for a in db.session.execute(sql_acoes).fetchall() if a[0]]

    if filtro_acao:
        sql_status = text("""
            SELECT DISTINCT [STATUS_RM]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
            WHERE [ACAO_GEIMO] = :acao
              AND [STATUS_RM] IS NOT NULL AND LTRIM(RTRIM([STATUS_RM])) <> ''
            ORDER BY [STATUS_RM]
        """)
        status_lista = [s[0] for s in db.session.execute(sql_status, {'acao': filtro_acao}).fetchall()]
    else:
        sql_status = text("""
            SELECT DISTINCT [STATUS_RM]
            FROM [BDDASHBOARDBI].[BDG].[MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA]
            WHERE [STATUS_RM] IS NOT NULL AND LTRIM(RTRIM([STATUS_RM])) <> ''
            ORDER BY [STATUS_RM]
        """)
        status_lista = [s[0] for s in db.session.execute(sql_status).fetchall()]

    return acoes, status_lista


def _perm_descricao_filtros(filtro_acao, filtro_status):
    """Texto curto dos filtros ativos, para exibir no cabeçalho."""
    partes = []
    if filtro_acao:
        partes.append('Ação GEIMO: ' + filtro_acao)
    if filtro_status:
        partes.append('Status RM: ' + ('(Em branco)' if filtro_status == '__VAZIO__' else filtro_status))
    return ' | '.join(partes)


def _perm_media(valores):
    """Média ignorando None (mesmo comportamento do AVG do SQL Server)."""
    validos = [v for v in valores if v is not None]
    return (sum(validos) / len(validos)) if validos else None


def _perm_medias_de_linhas(linhas):
    """Mesmo resultado de _perm_medias_gerais, mas calculado a partir das linhas já lidas."""
    resultado = {'total_contratos': len(linhas)}
    for indice, chave in ((2, 'geadi'), (3, 'geimo'), (4, 'resale')):
        valores = [l[indice] for l in linhas if l[indice] is not None]
        resultado[chave] = _perm_bloco_media(_perm_media(valores), len(valores))
    return resultado


@sumov_bp.route('/movimentacao-imovel/responsavel-cobranca')
@login_required
def movimentacao_imovel_responsavel_cobranca():
    """
    Painel geral (todos os usuários): média de permanência em dias e em meses
    na GEADI, na GEIMO e na RESALE.
    """
    try:
        # Filtros de Ação GEIMO e Status RM (todos os usuários)
        filtro_acao, filtro_status = _perm_filtros_acao_status()
        acoes, status_lista = _perm_listas_acao_status(filtro_acao)

        # Médias calculadas só com os contratos que atendem aos filtros
        medias = _perm_medias_de_linhas(_perm_ler_view(filtro_acao, filtro_status))

        setores = [
            {
                'sigla': 'GEADI',
                'descricao': 'Tempo médio de permanência na GEADI',
                'icone': 'fa-building',
                'cor': '#6c63ff',
                'cor_suave': '#eeedff',
                'media': medias['geadi'],
            },
            {
                'sigla': 'GEIMO',
                'descricao': 'Tempo médio de permanência na GEIMO',
                'icone': 'fa-house-user',
                'cor': '#0d9488',
                'cor_suave': '#e6f6f4',
                'media': medias['geimo'],
            },
            {
                'sigla': 'RESALE',
                'descricao': 'Tempo médio de permanência na RESALE',
                'icone': 'fa-store',
                'cor': '#d97706',
                'cor_suave': '#fdf3e3',
                'media': medias['resale'],
            },
        ]

        # Regra de cálculo de cada área (início, fim e descrição)
        for s in setores:
            s.update(PERM_REGRAS_CALCULO[s['sigla']])

        # Todas as médias continuam calculadas; só as áreas visíveis vão para a tela
        setores_visiveis = [s for s in setores if s['sigla'] not in PERM_OCULTAS_PAINEL_GERAL]

        # Largura dos cards no Bootstrap conforme a quantidade exibida (3 -> 4 col, 2 -> 6 col)
        col_lg = max(4, 12 // len(setores_visiveis)) if setores_visiveis else 12

        tem_dados = sum(s['media']['qtd'] for s in setores_visiveis) > 0

        return render_template(
            'sumov/movimentacao_imovel/responsavel_cobranca.html',
            setores=setores_visiveis,
            col_lg=col_lg,
            total_contratos=medias['total_contratos'],
            dias_por_mes=PERM_DIAS_POR_MES,
            obs_permanencia=PERM_OBS_DEVOLUCAO,
            tem_dados=tem_dados,
            pode_avancado=_perm_eh_admin_ou_moderador(),
            acoes=acoes,
            status_lista=status_lista,
            filtro_acao=filtro_acao,
            filtro_status=filtro_status,
            descricao_filtros=_perm_descricao_filtros(filtro_acao, filtro_status)
        )

    except Exception as e:
        import traceback
        traceback.print_exc()
        flash('Erro ao carregar o painel de Responsável Cobrança: {}'.format(str(e)), 'danger')
        return redirect(url_for('sumov.movimentacao_imovel'))


@sumov_bp.route('/movimentacao-imovel/responsavel-cobranca/analitico')
@login_required
def movimentacao_imovel_responsavel_cobranca_analitico():
    """
    Análise avançada (somente admin e moderador):
    - Indicadores (GEADI, GEIMO e RESALE) gerais ou do responsável filtrado.
    - Ranking de todos os responsáveis (sempre completo, destaca o filtrado).
    - Gráfico das médias por responsável.
    - Lista de contratos (respeita o filtro) para conferência das médias.
    """
    if not _perm_eh_admin_ou_moderador():
        flash('Acesso restrito a administradores e moderadores.', 'warning')
        return redirect(url_for('sumov.movimentacao_imovel_responsavel_cobranca'))

    try:
        filtro_responsavel = request.args.get('responsavel', '').strip()
        ordenar = request.args.get('ordenar', 'geadi').strip()
        if ordenar not in ('geadi', 'geimo', 'resale', 'qtd'):
            ordenar = 'geadi'

        # Filtros de Ação GEIMO e Status RM: definem o recorte de TODA a análise
        # (indicadores, médias gerais, ranking, gráfico e contratos).
        filtro_acao, filtro_status = _perm_filtros_acao_status()
        acoes, status_lista = _perm_listas_acao_status(filtro_acao)

        # ===== Leitura única da view (já com os filtros de Ação GEIMO / Status RM) =====
        linhas = _perm_ler_view(filtro_acao, filtro_status)

        # ===== Lista de responsáveis para o filtro =====
        lista_responsaveis = sorted({
            l[1] for l in linhas if l[1] is not None and str(l[1]).strip() != ''
        })
        # Mantém o responsável escolhido na lista mesmo se ele não tiver contratos no recorte
        if filtro_responsavel and filtro_responsavel not in lista_responsaveis:
            lista_responsaveis = sorted(lista_responsaveis + [filtro_responsavel])

        # ===== Indicadores: gerais e do filtro =====
        if filtro_responsavel:
            linhas_filtro = [l for l in linhas if (l[1] or '') == filtro_responsavel]
        else:
            linhas_filtro = linhas

        medias_gerais = _perm_medias_de_linhas(linhas)
        medias_filtro = _perm_medias_de_linhas(linhas_filtro) if filtro_responsavel else medias_gerais

        media_geral_geadi = medias_gerais['geadi']['dias']
        media_geral_geimo = medias_gerais['geimo']['dias']
        media_geral_resale = medias_gerais['resale']['dias']

        # ===== Ranking por responsável (sempre todos) =====
        grupos = {}
        for l in linhas:
            grupos.setdefault(l[1], []).append(l)

        ranking = []
        for responsavel, itens in grupos.items():
            v_geadi = [i[2] for i in itens if i[2] is not None]
            v_geimo = [i[3] for i in itens if i[3] is not None]
            v_resale = [i[4] for i in itens if i[4] is not None]
            m_geadi = _perm_media(v_geadi)
            m_geimo = _perm_media(v_geimo)
            m_resale = _perm_media(v_resale)
            ranking.append({
                'responsavel': responsavel or 'Sem responsável',
                'responsavel_valor': responsavel or '',
                'qtd': len(itens),
                'geadi': _perm_bloco_media(m_geadi, None),
                'geimo': _perm_bloco_media(m_geimo, None),
                'resale': _perm_bloco_media(m_resale, None),
                'max_geadi_fmt': _perm_fmt(max(v_geadi) if v_geadi else None, 0),
                'max_geimo_fmt': _perm_fmt(max(v_geimo) if v_geimo else None, 0),
                'min_geadi_fmt': _perm_fmt(min(v_geadi) if v_geadi else None, 0),
                'min_geimo_fmt': _perm_fmt(min(v_geimo) if v_geimo else None, 0),
                # Acima da média geral = mais lento que o conjunto
                'geadi_acima': (m_geadi is not None and media_geral_geadi is not None
                                and m_geadi > media_geral_geadi),
                'geimo_acima': (m_geimo is not None and media_geral_geimo is not None
                                and m_geimo > media_geral_geimo),
                'resale_acima': (m_resale is not None and media_geral_resale is not None
                                 and m_resale > media_geral_resale),
                'selecionado': bool(filtro_responsavel) and (responsavel or '') == filtro_responsavel,
            })

        # Ordenação: tempos -> menor primeiro (mais rápido = 1º); quantidade -> maior primeiro.
        # Responsáveis sem média no critério escolhido vão para o fim.
        if ordenar == 'qtd':
            ranking.sort(key=lambda x: (-x['qtd'], x['responsavel']))
        else:
            ranking.sort(key=lambda x: (
                x[ordenar]['dias'] is None,
                x[ordenar]['dias'] if x[ordenar]['dias'] is not None else 0,
                x['responsavel']
            ))

        for posicao, item in enumerate(ranking, start=1):
            item['posicao'] = posicao

        # ===== Dados do gráfico (médias por responsável, na ordem do ranking) =====
        grafico_ranking = {
            'labels': [x['responsavel'] for x in ranking],
            'geadi': [x['geadi']['dias'] for x in ranking],
            'geimo': [x['geimo']['dias'] for x in ranking],
            'media_geral_geadi': media_geral_geadi,
            'media_geral_geimo': media_geral_geimo,
            'dias_por_mes': PERM_DIAS_POR_MES,
        } if ranking else None

        # ===== Contratos (respeitam o filtro de responsável) =====
        contratos = []
        for l in sorted(linhas_filtro, key=lambda x: (str(x[1] or ''), str(x[0] or ''))):
            d_geadi, d_geimo, d_resale = l[2], l[3], l[4]
            contratos.append({
                'nu_contrato': l[0],
                'responsavel': l[1] or 'Sem responsável',
                'acao_geimo': l[5] or '',
                'status_rm': l[6] or '',
                'geadi_dias_fmt': _perm_fmt(d_geadi, 0),
                'geadi_meses_fmt': _perm_fmt(_perm_meses(d_geadi)),
                'geimo_dias_fmt': _perm_fmt(d_geimo, 0),
                'geimo_meses_fmt': _perm_fmt(_perm_meses(d_geimo)),
                'resale_dias_fmt': _perm_fmt(d_resale, 0),
                'resale_meses_fmt': _perm_fmt(_perm_meses(d_resale)),
                'geadi_acima': (d_geadi is not None and media_geral_geadi is not None
                                and d_geadi > media_geral_geadi),
                'geimo_acima': (d_geimo is not None and media_geral_geimo is not None
                                and d_geimo > media_geral_geimo),
            })

        # ===== Cards de indicadores =====
        indicadores = [
            {'sigla': 'GEADI', 'icone': 'fa-building', 'cor': '#6c63ff', 'cor_suave': '#eeedff',
             'media': medias_filtro['geadi'], 'geral': medias_gerais['geadi']},
            {'sigla': 'GEIMO', 'icone': 'fa-house-user', 'cor': '#0d9488', 'cor_suave': '#e6f6f4',
             'media': medias_filtro['geimo'], 'geral': medias_gerais['geimo']},
            {'sigla': 'RESALE', 'icone': 'fa-store', 'cor': '#d97706', 'cor_suave': '#fdf3e3',
             'media': medias_filtro['resale'], 'geral': medias_gerais['resale']},
        ]

        # Regra de cálculo de cada área (início, fim e descrição)
        for k in indicadores:
            k.update(PERM_REGRAS_CALCULO[k['sigla']])

        return render_template(
            'sumov/movimentacao_imovel/responsavel_cobranca_analitico.html',
            indicadores=indicadores,
            total_contratos=medias_filtro['total_contratos'],
            total_contratos_geral=medias_gerais['total_contratos'],
            ranking=ranking,
            grafico_ranking=grafico_ranking,
            contratos=contratos,
            lista_responsaveis=lista_responsaveis,
            filtro_responsavel=filtro_responsavel,
            ordenar=ordenar,
            dias_por_mes=PERM_DIAS_POR_MES,
            obs_permanencia=PERM_OBS_DEVOLUCAO,
            acoes=acoes,
            status_lista=status_lista,
            filtro_acao=filtro_acao,
            filtro_status=filtro_status,
            descricao_filtros=_perm_descricao_filtros(filtro_acao, filtro_status)
        )

    except Exception as e:
        import traceback
        traceback.print_exc()
        flash('Erro ao carregar a análise avançada: {}'.format(str(e)), 'danger')
        return redirect(url_for('sumov.movimentacao_imovel_responsavel_cobranca'))



@sumov_bp.route('/faturamento/ans-glosas/exportar-penalidades')
@login_required
def ans_glosas_exportar_penalidades():
    """
    Exporta para Excel as ocorrências da apuração selecionada que receberam
    Advertência, Reincidência e/ou Reiteração, com os valores de glosa.
    Não inclui justificativas.
    """
    from io import BytesIO
    from datetime import datetime
    from decimal import Decimal
    from flask import send_file
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.utils import get_column_letter
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log

    dt_param = (request.args.get('dt_apuracao') or '').strip()
    try:
        dt_obj = datetime.strptime(dt_param[:10], '%Y-%m-%d').date()
    except ValueError:
        flash('Data de apuração inválida para exportação.', 'warning')
        return redirect(url_for('sumov.ans_glosas'))
    dt_iso = dt_obj.strftime('%Y-%m-%d')
    dt_br = dt_obj.strftime('%d/%m/%Y')

    try:
        dados = AnsApuracao.listar_penalidades_exportacao(dt_iso)
        registros = dados['registros']
        if not registros:
            flash('Não há ocorrências com advertência, reincidência ou reiteração na apuração de %s.' % dt_br, 'info')
            return redirect(url_for('sumov.ans_glosas', dt_apuracao=dt_iso))

        par = dados['parametros']
        tot = dados['totais']

        # ===================== Estilos =====================
        AZUL = '2C3E6B'
        AZUL_CLARO = 'E8EDF7'
        ZEBRA = 'F5F7FB'
        CINZA_BORDA = 'D0D7E5'
        DESTAQUE = {'ADVERTENCIA': 'FFF3CD', 'REINCIDENCIA': 'FFE0B2', 'REITERACAO': 'F8D7DA'}
        FMT_MOEDA = '"R$" #,##0.00'
        FMT_DATA = 'DD/MM/YYYY'
        FMT_PERC = '0%'

        lado = Side(style='thin', color=CINZA_BORDA)
        borda = Border(left=lado, right=lado, top=lado, bottom=lado)
        fonte_padrao = Font(name='Calibri', size=10)
        fonte_cab = Font(name='Calibri', size=10, bold=True, color='FFFFFF')
        fonte_titulo = Font(name='Calibri', size=16, bold=True, color=AZUL)
        fonte_sub = Font(name='Calibri', size=10, italic=True, color='6C757D')
        fonte_total = Font(name='Calibri', size=10, bold=True, color=AZUL)
        fill_cab = PatternFill('solid', fgColor=AZUL)
        fill_total = PatternFill('solid', fgColor=AZUL_CLARO)
        fill_zebra = PatternFill('solid', fgColor=ZEBRA)
        centro = Alignment(horizontal='center', vertical='center', wrap_text=True)
        esquerda = Alignment(horizontal='left', vertical='center', wrap_text=True, indent=1)
        direita = Alignment(horizontal='right', vertical='center', indent=1)
        gerado_em = datetime.now().strftime('%d/%m/%Y às %H:%M')

        def valor_celula(valor, tipo):
            if valor is None:
                return None
            if tipo == 'simnao':
                return 'Sim' if str(valor) in ('1', 'True') else 'Não'
            if tipo == 'moeda':
                return float(valor)
            if tipo == 'data' and isinstance(valor, datetime):
                return valor.date()
            if isinstance(valor, Decimal):
                return int(valor) if valor == valor.to_integral_value() else float(valor)
            return valor

        def cabecalho_aba(ws, titulo, qtde_colunas):
            ult = get_column_letter(max(qtde_colunas, 1))
            ws.sheet_view.showGridLines = False
            ws.merge_cells('A1:%s1' % ult)
            ws['A1'] = titulo
            ws['A1'].font = fonte_titulo
            ws['A1'].alignment = Alignment(horizontal='left', vertical='center')
            ws.row_dimensions[1].height = 30
            ws.merge_cells('A2:%s2' % ult)
            ws['A2'] = 'Apuração: %s   |   Gerado em %s' % (dt_br, gerado_em)
            ws['A2'].font = fonte_sub
            ws.page_setup.orientation = 'landscape'
            ws.page_setup.fitToWidth = 1
            ws.page_setup.fitToHeight = 0
            ws.sheet_properties.pageSetUpPr.fitToPage = True

        def escrever_tabela(ws, titulo, colunas, linhas):
            """colunas = [(rótulo, chave, tipo, largura)] | tipo: texto, num, qtd, data, simnao, moeda"""
            cabecalho_aba(ws, titulo, len(colunas))
            hdr = 4
            for j, (rotulo, chave, tipo, largura) in enumerate(colunas, 1):
                cel = ws.cell(row=hdr, column=j, value=rotulo)
                cel.font = fonte_cab
                cel.fill = fill_cab
                cel.alignment = centro
                cel.border = borda
                ws.column_dimensions[get_column_letter(j)].width = largura
            ws.row_dimensions[hdr].height = 32

            lin = hdr + 1
            for i, reg in enumerate(linhas):
                for j, (rotulo, chave, tipo, largura) in enumerate(colunas, 1):
                    val = valor_celula(reg.get(chave), tipo)
                    cel = ws.cell(row=lin, column=j, value=val)
                    cel.font = fonte_padrao
                    cel.border = borda
                    if tipo == 'texto':
                        cel.alignment = esquerda
                    elif tipo == 'moeda':
                        cel.number_format = FMT_MOEDA
                        cel.alignment = direita
                    else:
                        cel.alignment = centro
                    if tipo == 'data':
                        cel.number_format = FMT_DATA
                    if i % 2 == 1:
                        cel.fill = fill_zebra
                    if tipo == 'simnao' and val == 'Sim' and chave in DESTAQUE:
                        cel.fill = PatternFill('solid', fgColor=DESTAQUE[chave])
                        cel.font = Font(name='Calibri', size=10, bold=True)
                ws.row_dimensions[lin].height = 18
                lin += 1

            # Linha de total
            primeira, ultima = hdr + 1, lin - 1
            for j, (rotulo, chave, tipo, largura) in enumerate(colunas, 1):
                letra = get_column_letter(j)
                cel = ws.cell(row=lin, column=j)
                if j == 1:
                    cel.value = 'TOTAL (%d)' % len(linhas)
                elif tipo in ('moeda', 'qtd'):
                    cel.value = '=SUM(%s%d:%s%d)' % (letra, primeira, letra, ultima)
                elif tipo == 'simnao' and chave in DESTAQUE:
                    cel.value = '=COUNTIF(%s%d:%s%d,"Sim")' % (letra, primeira, letra, ultima)
                cel.font = fonte_total
                cel.fill = fill_total
                cel.border = borda
                cel.alignment = direita if tipo == 'moeda' else centro
                if tipo == 'moeda':
                    cel.number_format = FMT_MOEDA
            ws.row_dimensions[lin].height = 22

            ult = get_column_letter(len(colunas))
            ws.freeze_panes = 'C%d' % (hdr + 1)
            ws.auto_filter.ref = 'A%d:%s%d' % (hdr, ult, max(ultima, hdr))

        COLUNAS_OCORRENCIAS = [
            ('Apuração', 'DT_APURACAO', 'data', 12),
            ('Ocorrência', 'nrOcorrencia', 'num', 12),
            ('Contrato', 'NR_CONTRATO', 'num', 16),
            ('Grupo', 'GRUPO', 'num', 8),
            ('Nome do grupo', 'NO_GRUPO', 'texto', 30),
            ('Item de serviço', 'itemServico', 'texto', 30),
            ('Prazo (dias)', 'PRAZO', 'num', 10),
            ('Abertura', 'DT_ABERTURA', 'data', 12),
            ('Andamento', 'DT_ANDAMENTO', 'data', 12),
            ('Efetivação', 'DT_EFETIVACAO', 'data', 12),
            ('Deferido', 'DT_DEFERIDO', 'data', 12),
            ('Qtde dias', 'QTDE_DIAS', 'num', 10),
            ('No prazo', 'NO_PRAZO', 'simnao', 10),
            ('Advertência', 'ADVERTENCIA', 'simnao', 12),
            ('Dt advertência', 'DT_ADVERTENCIA', 'data', 13),
            ('Reincidência', 'REINCIDENCIA', 'simnao', 12),
            ('Dt reincidência', 'DT_REINCIDENCIA', 'data', 14),
            ('Valor reincidência', 'VR_REINCIDENCIA', 'moeda', 16),
            ('Reiteração', 'REITERACAO', 'simnao', 11),
            ('Dt reiteração', 'DT_REITERACAO', 'data', 13),
            ('Valor reiteração', 'VR_REITERACAO', 'moeda', 16),
            ('Valor total glosa', 'VR_TOTAL', 'moeda', 17),
        ]

        COLUNAS_GRUPO = [
            ('Grupo', 'GRUPO', 'num', 8),
            ('Nome do grupo', 'NO_GRUPO', 'texto', 34),
            ('Ocorrências', 'QT_OCORRENCIAS', 'qtd', 12),
            ('Advertências', 'QT_ADVERTENCIA', 'qtd', 13),
            ('Reincidências', 'QT_REINCIDENCIA', 'qtd', 13),
            ('Valor reincidências', 'VR_REINCIDENCIA', 'moeda', 18),
            ('Reiterações', 'QT_REITERACAO', 'qtd', 12),
            ('Valor reiterações', 'VR_REITERACAO', 'moeda', 18),
            ('Valor total glosa', 'VR_TOTAL', 'moeda', 18),
        ]

        wb = Workbook()

        # ===================== Aba RESUMO =====================
        ws = wb.active
        ws.title = 'Resumo'
        cabecalho_aba(ws, 'ANS Glosas — Penalidades da Apuração', 3)
        ws.column_dimensions['A'].width = 40
        ws.column_dimensions['B'].width = 16
        ws.column_dimensions['C'].width = 22

        def titulo_secao(linha, texto, colunas_txt):
            for j, txt in enumerate(colunas_txt, 1):
                cel = ws.cell(row=linha, column=j, value=txt if j > 1 else texto)
                cel.font = fonte_cab
                cel.fill = fill_cab
                cel.border = borda
                cel.alignment = esquerda if j == 1 else centro
            ws.row_dimensions[linha].height = 22

        def linha_resumo(linha, valores, formatos, negrito=False, destaque=None):
            for j, (val, fmt) in enumerate(zip(valores, formatos), 1):
                cel = ws.cell(row=linha, column=j, value=val)
                cel.font = fonte_total if negrito else fonte_padrao
                cel.border = borda
                cel.alignment = esquerda if j == 1 else (direita if fmt == FMT_MOEDA else centro)
                if fmt:
                    cel.number_format = fmt
                if negrito:
                    cel.fill = fill_total
                elif destaque:
                    cel.fill = PatternFill('solid', fgColor=destaque)
            ws.row_dimensions[linha].height = 18

        # Parâmetros
        titulo_secao(4, 'Parâmetros de cálculo', ['', 'Valor', ''])
        ws.merge_cells('B4:C4')
        parametros = [
            ('Valor base da glosa', float(par['valor_base']), FMT_MOEDA),
            ('Percentual por reincidência', float(par['perc_reincidencia']), FMT_PERC),
            ('Valor unitário por reincidência', float(par['valor_reincidencia']), FMT_MOEDA),
            ('Percentual por reiteração', float(par['perc_reiteracao']), FMT_PERC),
            ('Valor unitário por reiteração', float(par['valor_reiteracao']), FMT_MOEDA),
        ]
        linha = 5
        for rot, val, fmt in parametros:
            ws.merge_cells('B%d:C%d' % (linha, linha))
            linha_resumo(linha, [rot, val], [None, fmt])
            ws.cell(row=linha, column=3).border = borda
            linha += 1

        # Totais
        linha += 1
        titulo_secao(linha, 'Totais da apuração', ['', 'Quantidade', 'Valor'])
        linha += 1
        linha_resumo(linha, ['Advertências', tot['qt_advertencia'], 'Sem valor financeiro'],
                     [None, None, None], destaque=DESTAQUE['ADVERTENCIA'])
        linha += 1
        linha_resumo(linha, ['Reincidências', tot['qt_reincidencia'], float(tot['vr_reincidencia'])],
                     [None, None, FMT_MOEDA], destaque=DESTAQUE['REINCIDENCIA'])
        linha += 1
        linha_resumo(linha, ['Reiterações', tot['qt_reiteracao'], float(tot['vr_reiteracao'])],
                     [None, None, FMT_MOEDA], destaque=DESTAQUE['REITERACAO'])
        linha += 1
        linha_resumo(linha, ['Total geral (%d ocorrências)' % tot['qt_ocorrencias'],
                             tot['qt_advertencia'] + tot['qt_reincidencia'] + tot['qt_reiteracao'],
                             float(tot['vr_total'])],
                     [None, None, FMT_MOEDA], negrito=True)

        linha += 2
        ws.merge_cells('A%d:C%d' % (linha, linha))
        ws.cell(row=linha, column=1,
                value='Obs.: relatório sem justificativas. Valores calculados por ocorrência '
                      '(reincidência = %s%% e reiteração = %s%% do valor base).'
                      % (int(par['perc_reincidencia'] * 100), int(par['perc_reiteracao'] * 100))).font = fonte_sub

        # ===================== Demais abas =====================
        escrever_tabela(wb.create_sheet('Por grupo'), 'Consolidado por grupo', COLUNAS_GRUPO, dados['por_grupo'])
        escrever_tabela(wb.create_sheet('Ocorrências'), 'Todas as ocorrências penalizadas',
                        COLUNAS_OCORRENCIAS, registros)

        abas_penalidade = [
            ('Advertências', 'ADVERTENCIA'),
            ('Reincidências', 'REINCIDENCIA'),
            ('Reiterações', 'REITERACAO'),
        ]
        for nome_aba, campo in abas_penalidade:
            filtradas = [r for r in registros if r.get(campo) == 1]
            if filtradas:
                escrever_tabela(wb.create_sheet(nome_aba), 'Ocorrências com %s' % nome_aba.lower(),
                                COLUNAS_OCORRENCIAS, filtradas)

        saida = BytesIO()
        wb.save(saida)
        saida.seek(0)

        registrar_log(
            acao='exportar',
            entidade='ans_penalidades_excel',
            entidade_id=None,
            descricao='Exportação penalidades ANS %s - %d ocorrências, total R$ %s'
                      % (dt_br, tot['qt_ocorrencias'], tot['vr_total'])
        )

        nome = 'ans_penalidades_%s_%s.xlsx' % (dt_obj.strftime('%Y%m%d'), datetime.now().strftime('%Y%m%d_%H%M%S'))
        return send_file(saida,
                         mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                         as_attachment=True,
                         download_name=nome)

    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        flash('Erro ao exportar penalidades: %s' % str(e), 'danger')
        return redirect(url_for('sumov.ans_glosas', dt_apuracao=dt_iso))

@sumov_bp.route('/faturamento/ans-glosas/tarifa', methods=['GET'])
@login_required
def ans_glosas_obter_tarifa():
    """Retorna a última data e o valor da tarifa do prestador (TB061)."""
    from flask import jsonify
    from app.models.ans_apuracao import AnsApuracao

    try:
        tarifa = AnsApuracao.obter_ultima_tarifa()
        if tarifa is None:
            return jsonify({'success': False, 'message': 'Não há tarifa cadastrada na TB061.'})

        dt = tarifa['dt_apuracao']
        return jsonify({
            'success': True,
            'dt_apuracao': str(dt)[:10],
            'dt_br': dt.strftime('%d/%m/%Y') if hasattr(dt, 'strftime') else str(dt)[:10],
            'vr_tarifa': float(tarifa['vr_tarifa']) if tarifa['vr_tarifa'] is not None else 0.0
        })
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao consultar a tarifa: {}'.format(str(e))})


@sumov_bp.route('/faturamento/ans-glosas/tarifa/alterar', methods=['POST'])
@login_required
def ans_glosas_alterar_tarifa():
    """Altera o VR_TARIFA da última data da TB061."""
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
    from flask import jsonify
    from app.models.ans_apuracao import AnsApuracao
    from app.utils.audit import registrar_log

    dados = request.get_json(silent=True) or {}
    dt_apuracao = str(dados.get('dt_apuracao') or '').strip()[:10]
    valor_txt = str(dados.get('vr_tarifa') or '').strip().replace('R$', '').replace(' ', '')

    if not dt_apuracao:
        return jsonify({'success': False, 'message': 'Data da tarifa não informada.'})

    # Aceita "258,66", "1.258,66" ou "258.66"
    if ',' in valor_txt:
        valor_txt = valor_txt.replace('.', '').replace(',', '.')
    try:
        novo_valor = Decimal(valor_txt).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return jsonify({'success': False, 'message': 'Valor de tarifa inválido.'})

    if novo_valor <= 0:
        return jsonify({'success': False, 'message': 'A tarifa deve ser maior que zero.'})
    if novo_valor > Decimal('99999.99'):
        return jsonify({'success': False, 'message': 'Valor de tarifa acima do permitido.'})

    try:
        ok, msg, info = AnsApuracao.alterar_ultima_tarifa(dt_apuracao, novo_valor)
        if not ok:
            return jsonify({'success': False, 'message': msg})

        registrar_log(
            acao='editar',
            entidade='ans_tarifa_prestador',
            entidade_id=None,
            descricao='Tarifa TB061 da data {}: de R$ {} para R$ {}'.format(
                info['dt_apuracao'], info['vr_anterior'], info['vr_novo'])
        )
        return jsonify({'success': True, 'message': msg})
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        return jsonify({'success': False, 'message': 'Erro ao alterar a tarifa: {}'.format(str(e))})


# =====================================================
# VENCIMENTO DE LAUDOS
# =====================================================

LAUDOS_POR_PAGINA = 50


@sumov_bp.route('/vencimento-laudos')
@login_required
def vencimento_laudos():
    """Vencimento de Laudos: alertas, filtros e lista dos imóveis"""
    from app.utils import laudos as calc

    filtros = calc.ler_filtros(request.args)
    try:
        todos = calc.buscar_laudos()
        erro = False
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        flash('Erro ao consultar os laudos: {}'.format(str(e)), 'danger')
        todos, erro = [], True

    base = calc.filtrar_cadastro(todos, filtros)
    itens = calc.ordenar(calc.filtrar_prazo(base, filtros), filtros['ordem'], filtros['dir'])
    paginas = max(1, (len(itens) + LAUDOS_POR_PAGINA - 1) // LAUDOS_POR_PAGINA)
    pagina = min(max(request.args.get('pagina', 1, type=int) or 1, 1), paginas)
    inicio = (pagina - 1) * LAUDOS_POR_PAGINA

    args = calc.filtros_para_url(filtros)
    # Links dos cartões e do gráfico: mantêm os filtros do imóvel e trocam só o prazo
    args_cadastro = dict((k, v) for k, v in args.items() if k in ('imovel', 'situacao', 'valor'))
    return render_template(
        'sumov/vencimento_laudos/index.html',
        itens=itens[inicio:inicio + LAUDOS_POR_PAGINA], total_filtrado=len(itens), inicio=inicio,
        pagina=pagina, paginas=paginas, resumo=calc.resumir(base), erro=erro,
        estoque=calc.total_estoque(todos),      # sempre o estoque inteiro, sem os filtros da tela
        situacoes=sorted(set(x['situacao'] for x in todos if x['situacao'])),
        filtros=filtros, args=args, args_cadastro=args_cadastro,
        faixas=calc.FAIXAS, prazos=calc.PRAZOS,
        regra={'limite': calc.moeda(calc.LIMITE_VALOR), 'acima': calc.ANOS_ACIMA, 'ate': calc.ANOS_ATE})


@sumov_bp.route('/vencimento-laudos/exportar')
@login_required
def vencimento_laudos_exportar():
    """Exporta o Vencimento de Laudos para Excel, com os filtros da tela"""
    from app.utils import laudos as calc

    filtros = calc.ler_filtros(request.args)
    try:
        base = calc.filtrar_cadastro(calc.buscar_laudos(), filtros)
        itens = calc.ordenar(calc.filtrar_prazo(base, filtros), filtros['ordem'], filtros['dir'])
        arquivo = calc.gerar_excel(itens, filtros, current_user.nome)
        registrar_log(
            acao='exportar',
            entidade='vencimento_laudos',
            entidade_id=None,
            descricao='Exportação Excel de Vencimento de Laudos - {} registros ({})'.format(
                len(itens), calc.descrever_filtros(filtros))[:255]      # tamanho da coluna
        )
        return send_file(
            arquivo, as_attachment=True,
            download_name='vencimento_laudos_{}.xlsx'.format(datetime.now().strftime('%Y%m%d_%H%M')),
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
    except Exception as e:
        db.session.rollback()
        import traceback
        traceback.print_exc()
        flash('Erro ao exportar os laudos: {}'.format(str(e)), 'danger')
        return redirect(url_for('sumov.vencimento_laudos', **calc.filtros_para_url(filtros)))
