# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Consultar Vendas (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_vendas',
    'nome': 'Consultar Vendas',
    'icone': 'fa-search-dollar',
    'endpoint_voltar': 'sumov.consultar_vendas',
    'resumo': (
        'Consulta as vendas de imóveis do RM/TOTVS e controla o acerto das despesas que foram pagas depois da venda.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: ele lê tabelas e views prontas e grava só a '
        'situação do acerto.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/consultar-vendas']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'MOV_TB023_VENDA_IMOVEIS_RM_TOTVS', 'categoria': 'ENTRADA', 'titulo': 'Vendas do RM/TOTVS',
            'guarda': 'Imóvel, data, valor e código da situação de cada venda.',
            'origem': 'Carga do RM/TOTVS. O portal só lê.',
            'quando': 'A cada consulta.',
            'uso': 'Fornece as linhas e o valor total da tela Consultar Vendas.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PAR_TB018_SITUACAO_VENDA_IMOVEIS', 'categoria': 'PARAMETRO', 'titulo': 'Situações da venda',
            'guarda': 'Código e descrição das situações de venda.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'A cada consulta.',
            'uso': 'Dá nome à situação e monta o filtro.',
            'obs': 'Venda com situação que não está nesta tabela não aparece na consulta.',
        },
        {
            'nome': 'PAR_TB032_SITUACAO_ACERTO_PGTO_POSVENDA', 'categoria': 'PARAMETRO', 'titulo': 'Situações do acerto',
            'guarda': 'Código e descrição das situações de acerto da despesa, como Devolvido e Perda.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir as despesas pós-venda e ao salvar uma situação.',
            'uso': 'Monta a lista de situações e confirma a descrição na hora de gravar.',
            'obs': 'No resumo por situação, Devolvido entra com valor negativo.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA', 'categoria': 'CADASTRO',
            'titulo': 'Acerto de cada despesa',
            'guarda': 'Uma linha por ocorrência, com a situação do acerto, a observação e o comentário.',
            'origem': 'Digitada na tela Despesas Pagas Pós Venda.',
            'quando': 'Ao escolher a situação ou salvar um comentário.',
            'uso': 'Completa a lista de despesas e os totais por situação.',
            'obs': 'Ao limpar a situação, a linha continua se houver texto; sem situação e sem texto, ela é apagada.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'MOV_VW010_PGTO_DESPESAS_POS_VENDA', 'categoria': 'VIEW', 'titulo': 'Despesas pagas após a venda',
            'guarda': 'As despesas pagas depois da venda do imóvel, com contrato, ocorrência, item, valor e dados da venda.',
            'quando': 'Ao abrir a tela, filtrar e rolar a lista.',
            'uso': 'Fornece as linhas, os totais e os filtros de ano, item e situação da venda.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada situação ou comentário salvo ou removido.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'vendas', 'nome': 'Consultar vendas', 'icone': 'fa-search-dollar',
            'quando': 'Ao abrir a tela ou aplicar filtros.',
            'etapas': [
                {
                    'titulo': 'Buscar as vendas', 'funcao': 'consultar_vendas',
                    'texto': 'Filtra as vendas por imóvel, situação, data e valor, e soma o total.',
                    'le': ['MOV_TB023_VENDA_IMOVEIS_RM_TOTVS', 'PAR_TB018_SITUACAO_VENDA_IMOVEIS'],
                },
            ],
        },
        {
            'id': 'posvenda', 'nome': 'Despesas pós-venda', 'icone': 'fa-money-check-alt',
            'quando': 'Quando é preciso acertar uma despesa paga depois da venda.',
            'etapas': [
                {
                    'titulo': 'Montar a lista e os totais', 'funcao': 'despesas_pos_venda',
                    'texto': 'Junta a despesa com o acerto já registrado, 30 linhas por vez, e resume por situação.',
                    'le': ['MOV_VW010_PGTO_DESPESAS_POS_VENDA', 'MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA',
                           'PAR_TB032_SITUACAO_ACERTO_PGTO_POSVENDA'],
                },
                {
                    'titulo': 'Classificar o acerto', 'funcao': 'despesas_pos_venda_salvar',
                    'texto': 'Confere a situação no cadastro e grava ou atualiza a linha da ocorrência. Situação vazia remove a '
                             'classificação.',
                    'le': ['PAR_TB032_SITUACAO_ACERTO_PGTO_POSVENDA', 'MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA'],
                    'grava': [('MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA', 'grava'),
                              ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Comentar', 'funcao': 'despesas_pos_venda_comentario',
                    'texto': 'Grava o comentário e a observação sem mexer na situação.',
                    'le': ['MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA'],
                    'grava': [('MOV_TB054_OCORRENCIA_SIT_NEGOCIACAO_PGTO_POSVENDA', 'grava'),
                              ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
