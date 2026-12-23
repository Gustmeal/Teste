# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Despesas e Pagamentos (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_despesas',
    'nome': 'Despesas e Pagamentos',
    'icone': 'fa-money-check-alt',
    'endpoint_voltar': 'sumov.despesas_pagamentos',
    'resumo': (
        'Registro dos pagamentos de despesas dos contratos feitos pela SUMOV e conferência deles com os lançamentos do '
        'SISGEA e do SISCOR.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: o pagamento é gravado direto na tabela final.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/models/despesas_analitico.py',
        'app/models/diferenca_despesas_siscor.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/despesas-pagamentos']},

    'tabelas': [
        # ---------------- Cadastro ----------------
        {
            'nome': 'MOV_TB004_DESPESAS_ANALITICO', 'categoria': 'CADASTRO', 'titulo': 'Despesas dos contratos',
            'guarda': 'Cada despesa paga, com contrato, ocorrência, item de serviço, datas, valor e forma de pagamento.',
            'origem': 'Duas origens na mesma tabela: a tela grava com NO_ORIGEM_REGISTRO = SUMOV; as linhas do SISGEA chegam '
                      'prontas por carga externa.',
            'quando': 'A cada pagamento salvo na tela Novo Pagamento.',
            'uso': 'Alimenta os totais, a lista de registros e a comparação SUMOV x SISGEA.',
            'obs': 'A ocorrência é o número do contrato seguido de uma sequência de 6 dígitos. Pagamento igual já lançado pela '
                   'SUMOV é bloqueado; se o igual for do SISGEA, a tela pede confirmação. As telas não editam nem excluem.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PAR_TB007_OCORRENCIAS_MOV_ITEM_SERVICO', 'categoria': 'PARAMETRO', 'titulo': 'Itens de serviço',
            'guarda': 'Código e descrição dos itens de serviço das ocorrências.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Lida ao abrir a tela de novo pagamento, ao salvar e na análise.',
            'uso': 'Monta a lista de itens e fornece a descrição gravada junto com o pagamento.',
            'obs': 'A tela oferece só 16 itens, e essa lista está escrita no código. O código do SISCOR gravado na despesa '
                   '(1159, 1490 ou 1491) também é definido no código, conforme o item.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'MOV_VW002_DIFERENCA_DESPESAS_X_SISCOR', 'categoria': 'VIEW', 'titulo': 'Diferença entre despesas e SISCOR',
            'guarda': 'O valor das despesas ao lado do valor do SISCOR, com a diferença, por data e item.',
            'quando': 'Lida ao abrir a tela Diferença SISCOR e a cada pesquisa.',
            'uso': 'Fornece as datas do filtro e as linhas da conferência.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada pagamento registrado.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'registrar', 'nome': 'Registrar pagamento', 'icone': 'fa-plus-circle',
            'quando': 'Quando a SUMOV lança uma despesa paga.',
            'etapas': [
                {
                    'titulo': 'Procurar pagamento igual', 'funcao': 'verificar_duplicata_despesa',
                    'texto': 'Antes de salvar, procura uma despesa igual na tabela e informa se ela veio da SUMOV ou do SISGEA.',
                    'le': ['MOV_TB004_DESPESAS_ANALITICO'],
                },
                {
                    'titulo': 'Gravar o pagamento', 'funcao': 'nova_despesa',
                    'texto': 'Busca a descrição do item, gera o número da ocorrência e grava a despesa com origem SUMOV e a '
                             'data de hoje como referência.',
                    'le': ['PAR_TB007_OCORRENCIAS_MOV_ITEM_SERVICO', 'MOV_TB004_DESPESAS_ANALITICO'],
                    'grava': [('MOV_TB004_DESPESAS_ANALITICO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'consultar', 'nome': 'Consultar', 'icone': 'fa-list',
            'quando': 'Ao abrir a tela inicial ou a lista de registros.',
            'etapas': [
                {
                    'titulo': 'Totais da tela inicial', 'funcao': 'despesas_pagamentos',
                    'texto': 'Conta os registros da SUMOV, os do mês e soma o valor pago.',
                    'le': ['MOV_TB004_DESPESAS_ANALITICO'],
                },
                {
                    'titulo': 'Lista de pagamentos', 'funcao': 'lista_despesas',
                    'texto': 'Mostra os pagamentos lançados pela SUMOV.',
                    'le': ['MOV_TB004_DESPESAS_ANALITICO'],
                },
            ],
        },
        {
            'id': 'conferir', 'nome': 'Conferir', 'icone': 'fa-balance-scale',
            'quando': 'Quando é preciso comparar os lançamentos com os outros sistemas.',
            'etapas': [
                {
                    'titulo': 'SUMOV x SISGEA', 'funcao': 'buscar_analise_pagamentos',
                    'texto': 'Soma, por mês e item, o que a SUMOV lançou e o que veio do SISGEA. As duas somas saem da mesma '
                             'tabela, separadas pela origem do registro.',
                    'le': ['MOV_TB004_DESPESAS_ANALITICO'],
                },
                {
                    'titulo': 'Despesas x SISCOR', 'funcao': 'buscar_diferenca_siscor',
                    'texto': 'Lê a view já calculada pelo SQL Server para a data escolhida.',
                    'le': ['MOV_VW002_DIFERENCA_DESPESAS_X_SISCOR'],
                },
            ],
        },
    ],
}
