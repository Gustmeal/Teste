# -*- coding: utf-8 -*-
"""
Documentação das tabelas dos Demonstrativos SUCOR.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'demonstrativo_sucor',
    'nome': 'Demonstrativos SUCOR',
    'icone': 'fa-chart-bar',
    'endpoint_voltar': 'demonstrativo_sucor.index',
    'resumo': (
        'Compara um demonstrativo contábil entre dois meses, calcula a variação de cada item e permite ajustar e justificar '
        'essa variação.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: a comparação é calculada na hora da consulta e só a '
        'justificativa é gravada.'
    ),

    'arquivos': [
        'app/routes/demonstrativo_sucor_routes.py',
        'app/models/demonstrativo_sucor.py',
    ],

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'COR_DEM_TB005_DEMONSTRATIVOS_MESES', 'categoria': 'ENTRADA', 'titulo': 'Demonstrativos por mês',
            'guarda': 'Cada item de cada demonstrativo em um ano, com uma coluna de valor para cada mês (JAN a DEZ).',
            'origem': 'Carga feita fora do portal. O aplicativo só lê.',
            'quando': 'Ao abrir a tela e a cada comparação.',
            'uso': 'Monta as listas de demonstrativo e de ano e fornece os valores dos dois períodos.',
            'obs': 'O mês escolhido define a coluna lida. Item ou mês sem valor entra na comparação como zero.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'COR_DEM_TB006_JUSTIFICATIVAS', 'categoria': 'CADASTRO', 'titulo': 'Justificativas da variação',
            'guarda': 'O valor ajustado da variação e a descrição do motivo, por item e mês.',
            'origem': 'Janela Editar Justificativa, na tela de comparação.',
            'quando': 'Ao salvar. Se o item já tem justificativa no mês, ela é substituída. Excluir apaga a linha.',
            'uso': 'O valor ajustado aparece no lugar da variação calculada e entra no total.',
            'obs': 'É identificada pelo primeiro dia do mês de comparação, pelo demonstrativo e pela ordem do item. O mês base '
                   'não é guardado, então a mesma justificativa vale para qualquer base. A tabela não registra o usuário, e o '
                   'aplicativo não grava na auditoria.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'comparar', 'nome': 'Comparar períodos', 'icone': 'fa-balance-scale',
            'quando': 'Quando é preciso explicar a mudança de um mês para outro.',
            'etapas': [
                {
                    'titulo': 'Escolher demonstrativo e períodos', 'funcao': 'index',
                    'texto': 'Lista os demonstrativos e os anos que existem na tabela.',
                    'le': ['COR_DEM_TB005_DEMONSTRATIVOS_MESES'],
                },
                {
                    'titulo': 'Calcular a variação', 'funcao': 'comparar_demonstrativos',
                    'texto': 'Lê o valor de cada item nos dois meses e subtrai o período base do período de comparação. Se houver '
                             'justificativa para o mês de comparação, mostra o valor ajustado.',
                    'le': ['COR_DEM_TB005_DEMONSTRATIVOS_MESES', 'COR_DEM_TB006_JUSTIFICATIVAS'],
                },
            ],
        },
        {
            'id': 'justificar', 'nome': 'Justificar', 'icone': 'fa-comment-dots',
            'quando': 'Quando a variação precisa de ajuste ou explicação.',
            'etapas': [
                {
                    'titulo': 'Salvar a justificativa', 'funcao': 'salvar_justificativa',
                    'texto': 'Procura a justificativa do item naquele mês e atualiza ou inclui. Os valores do demonstrativo não '
                             'mudam.',
                    'le': ['COR_DEM_TB006_JUSTIFICATIVAS'],
                    'grava': [('COR_DEM_TB006_JUSTIFICATIVAS', 'grava')],
                },
                {
                    'titulo': 'Excluir a justificativa', 'funcao': 'excluir_justificativa',
                    'texto': 'Apaga a linha, e a tela volta a mostrar a variação calculada.',
                    'le': ['COR_DEM_TB006_JUSTIFICATIVAS'],
                    'grava': [('COR_DEM_TB006_JUSTIFICATIVAS', 'apaga')],
                },
            ],
        },
    ],
}
