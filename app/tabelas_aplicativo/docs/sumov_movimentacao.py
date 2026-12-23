# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Movimentação de Imóvel (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_movimentacao',
    'nome': 'Movimentação de Imóvel',
    'icone': 'fa-exchange-alt',
    'endpoint_voltar': 'sumov.movimentacao_imovel',
    'resumo': (
        'Acompanha o caminho do imóvel entre GEADI, SUMOV, GEIMO e Resale, com a ação da GEIMO e o tempo que ele ficou em '
        'cada área.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: os tempos de permanência são calculados por uma '
        'view na hora da consulta.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/models/config_movimentacao_imovel.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/movimentacao-imovel']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'HAB_TB001_CONTRATO', 'categoria': 'ENTRADA', 'titulo': 'Contratos habitacionais',
            'guarda': 'O cadastro dos contratos.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Enquanto o número é digitado e de novo ao salvar.',
            'uso': 'Confirma que o contrato existe. Sem ele, a inclusão é recusada.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA', 'categoria': 'CADASTRO', 'titulo': 'Movimentações',
            'guarda': 'O contrato, o responsável, as datas de cada envio, a ação e a observação da GEIMO e o status do RM.',
            'origem': 'Telas Incluir e Editar.',
            'quando': 'Ao incluir ou editar.',
            'uso': 'Alimenta a lista, os filtros, o Excel e a Gestão SUMOV.',
            'obs': 'As datas de envio à GEIMO e de recebimento repetem sempre a data de envio da GEADI. A ação de código 4 '
                   'limpa as três datas. O status do RM é gravado na inclusão e a tela de edição não o atualiza.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'MOV_TB057_TIPO_ACAO_GEIMO', 'categoria': 'PARAMETRO', 'titulo': 'Ações da GEIMO',
            'guarda': 'Código e descrição das ações possíveis.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir a lista e a edição.',
            'uso': 'Monta o filtro e a escolha da ação. A movimentação guarda a descrição, e não o código.',
        },
        {
            'nome': 'MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL', 'categoria': 'PARAMETRO', 'titulo': 'Liberação dos campos da GEIMO',
            'guarda': 'Se os campos da GEIMO estão liberados para todos, quem mudou e quando.',
            'origem': 'Botão Liberar campos GEIMO, só para administrador e moderador.',
            'quando': 'A cada clique em liberar ou encerrar.',
            'uso': 'Ligada, permite que qualquer usuário edite os campos da GEIMO.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'MOV_VW013_IMOVEIS_STATUS_RM', 'categoria': 'VIEW', 'titulo': 'Status do imóvel no RM',
            'guarda': 'A situação atual do imóvel de cada contrato.',
            'quando': 'Ao incluir uma movimentação.',
            'uso': 'Preenche o status do RM. Se o contrato não estiver na view, grava Sem Status.',
        },
        {
            'nome': 'MOV_VW016_GESTAO_SUMOV_PERMANENCIA', 'categoria': 'VIEW', 'titulo': 'Tempo de permanência',
            'guarda': 'Quantos dias cada contrato ficou na GEADI, na GEIMO e na Resale.',
            'quando': 'Ao abrir a lista e a Gestão SUMOV.',
            'uso': 'Mostra os prazos na lista e as médias por responsável na Gestão SUMOV.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'PES_TB001_EMPREGADOS', 'categoria': 'APOIO', 'titulo': 'Empregados',
            'guarda': 'Cadastro de empregados, com setor e situação.',
            'origem': 'Tabela de pessoal do portal.',
            'quando': 'Ao incluir e ao verificar a permissão de edição.',
            'uso': 'Monta a lista de responsáveis com os ativos da GEADI e diz se o usuário é da GEIMO.',
        },
        {
            'nome': 'APK_TB002_USUARIOS', 'categoria': 'APOIO', 'titulo': 'Usuários do portal',
            'guarda': 'Os usuários, o perfil e o vínculo com o empregado.',
            'origem': 'Cadastro de usuários do portal.',
            'quando': 'Ao abrir a edição.',
            'uso': 'Liga o usuário ao empregado para decidir se ele pode editar os campos da GEIMO.',
        },
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada inclusão, edição ou mudança da liberação.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'incluir', 'nome': 'Incluir', 'icone': 'fa-plus-circle',
            'quando': 'Quando a GEADI envia um imóvel para a SUMOV.',
            'etapas': [
                {
                    'titulo': 'Conferir o contrato', 'funcao': 'movimentacao_imovel_verificar_contrato',
                    'texto': 'Enquanto o número é digitado, avisa se o contrato existe.',
                    'le': ['HAB_TB001_CONTRATO'],
                },
                {
                    'titulo': 'Gravar a movimentação', 'funcao': 'movimentacao_imovel_nova',
                    'texto': 'Confere o contrato outra vez, busca o status no RM e grava com a data de hoje nas três datas de '
                             'envio e recebimento.',
                    'le': ['HAB_TB001_CONTRATO', 'MOV_VW013_IMOVEIS_STATUS_RM', 'PES_TB001_EMPREGADOS'],
                    'grava': [('MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'acompanhar', 'nome': 'Acompanhar e editar', 'icone': 'fa-edit',
            'quando': 'No dia a dia, até o envio à Resale.',
            'etapas': [
                {
                    'titulo': 'Lista com filtros', 'funcao': 'movimentacao_imovel',
                    'texto': 'Junta cada movimentação com os prazos de permanência.',
                    'le': ['MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA', 'MOV_VW016_GESTAO_SUMOV_PERMANENCIA',
                           'MOV_TB057_TIPO_ACAO_GEIMO', 'MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL'],
                },
                {
                    'titulo': 'Liberar os campos da GEIMO', 'funcao': 'movimentacao_imovel_liberacao_geimo',
                    'texto': 'Liga ou desliga a liberação provisória para todos os usuários.',
                    'le': ['MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL'],
                    'grava': [('MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Editar', 'funcao': 'movimentacao_imovel_editar',
                    'texto': 'Verifica a permissão e grava a ação, a observação e o envio à Resale. A data da ação é a de hoje '
                             'quando a ação muda.',
                    'le': ['MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA', 'MOV_TB057_TIPO_ACAO_GEIMO',
                           'MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL', 'APK_TB002_USUARIOS', 'PES_TB001_EMPREGADOS'],
                    'grava': [('MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA', 'atualiza'),
                              ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Exportar', 'funcao': 'movimentacao_imovel_exportar',
                    'texto': 'Gera o Excel com os mesmos filtros da tela.',
                    'le': ['MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA'],
                },
            ],
        },
        {
            'id': 'gestao', 'nome': 'Gestão SUMOV', 'icone': 'fa-stopwatch',
            'quando': 'Para medir quanto tempo os imóveis ficam em cada área.',
            'etapas': [
                {
                    'titulo': 'Médias de permanência', 'funcao': '_perm_ler_view',
                    'texto': 'Lê os tempos da view, junta ação e status da movimentação e calcula as médias por responsável.',
                    'le': ['MOV_VW016_GESTAO_SUMOV_PERMANENCIA', 'MOV_TB056_CONTROLE_REGULARIZACAO_IMOVEIS_VENDA',
                           'MOV_TB057_TIPO_ACAO_GEIMO'],
                },
            ],
        },
    ],
}
