# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Cobrado vs Repassado.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'cobrado_repassado',
    'nome': 'Cobrado vs Repassado',
    'icone': 'fa-exchange-alt',
    'endpoint_voltar': 'cobrado_repassado.index',
    'resumo': (
        'Compara o que a EMGEA cobra da CAIXA com o que ela já repassou, e registra qual repasse corresponde a qual '
        'pendência.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: ele lê as pendências e os repasses prontos e grava só '
        'a ligação entre elas.'
    ),

    'arquivos': [
        'app/routes/cobrado_repassado_routes.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'PEN_TB013_TABELA_PRINCIPAL', 'categoria': 'ENTRADA', 'titulo': 'Pendências (valores cobrados)',
            'guarda': 'As pendências por contrato, com valor da falha, devedor, carteira, ocorrência, status e ofício.',
            'origem': 'Carga feita fora deste aplicativo. A Cláusula de Prejuízo do SISCalculo também inclui linhas nela.',
            'quando': 'A cada consulta ou listagem.',
            'uso': 'Fornece o lado cobrado: só entram as pendências com valor positivo em que o devedor é a CAIXA.',
            'obs': 'A tela Inclusão de Pendências grava em outra tabela, a PEN_TB015. Aqui as pendências marcadas como '
                   'excluídas não são filtradas.',
        },
        {
            'nome': 'AEX_TB002_ANALITICO', 'categoria': 'ENTRADA', 'titulo': 'Arrecadação analítica (valores repassados)',
            'guarda': 'Os lançamentos dos repasses, com contrato, valor, datas, tipo de processo e tipo de despesa.',
            'origem': 'Carga da arrecadação externa. O portal só lê.',
            'quando': 'Ao consultar um contrato e ao listar as vinculações.',
            'uso': 'Fornece o lado repassado: só entram os valores positivos.',
            'obs': 'O número do contrato é procurado em vários formatos, com e sem zeros à esquerda. Se nada for achado, a busca '
                   'aceita qualquer contrato que contenha aquele número.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PEN_TB007_CARTEIRAS', 'categoria': 'PARAMETRO', 'titulo': 'Carteiras',
            'guarda': 'Código e descrição das carteiras.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'A cada consulta ou listagem.',
            'uso': 'Mostra o nome da carteira e monta o filtro da lista de contratos.',
        },
        {
            'nome': 'PEN_TB001_OCORRENCIAS', 'categoria': 'PARAMETRO', 'titulo': 'Tipos de ocorrência',
            'guarda': 'Código e descrição das ocorrências.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'A cada consulta ou listagem.',
            'uso': 'Mostra o nome da ocorrência.',
        },
        {
            'nome': 'PEN_TB003_STATUS_OCORRENCIA', 'categoria': 'PARAMETRO', 'titulo': 'Situações da pendência',
            'guarda': 'Código e descrição das situações.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'A cada consulta ou listagem.',
            'uso': 'Mostra o nome do status.',
        },
        {
            'nome': 'PEN_TB002_OFICIOS', 'categoria': 'PARAMETRO', 'titulo': 'Ofícios',
            'guarda': 'Número, data e vigência do contrato com a CAIXA de cada ofício.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'A cada consulta ou listagem.',
            'uso': 'Mostra a data do ofício ligado à pendência.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'PEN_TB011_RELACIONA_VLR_REPASSADO', 'categoria': 'RESULTADO', 'titulo': 'Vinculações',
            'guarda': 'Uma linha para cada par de pendência e lançamento repassado, com observação, responsável e data da '
                      'análise.',
            'origem': 'Botão de salvar da tela de resultado da consulta.',
            'quando': 'Ao salvar uma vinculação. Excluir apaga a linha.',
            'uso': 'Marca os contratos já analisados e alimenta a tela Vinculações Realizadas.',
            'obs': 'Pode ter a pendência vazia (repasse sem cobrança) ou o lançamento vazio (só observação). Um par que já '
                   'existe não é gravado de novo.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada consulta de contrato, vinculação salva ou excluída.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # O FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'comparar', 'nome': 'Comparar e vincular', 'icone': 'fa-link',
            'quando': 'Quando é preciso saber se uma cobrança já foi paga pela CAIXA.',
            'etapas': [
                {
                    'titulo': 'Escolher o contrato', 'funcao': 'listar_contratos',
                    'texto': 'Lista os contratos com pendência da CAIXA, com filtro de carteira, e marca os que já têm '
                             'vinculação. O número também pode ser digitado direto.',
                    'le': ['PEN_TB013_TABELA_PRINCIPAL', 'PEN_TB007_CARTEIRAS', 'PEN_TB003_STATUS_OCORRENCIA',
                           'PEN_TB001_OCORRENCIAS', 'PEN_TB002_OFICIOS', 'PEN_TB011_RELACIONA_VLR_REPASSADO',
                           'AEX_TB002_ANALITICO'],
                },
                {
                    'titulo': 'Comparar os dois lados', 'funcao': 'consultar',
                    'texto': 'Mostra as pendências cobradas da CAIXA ao lado dos valores positivos dos repasses do mesmo '
                             'contrato.',
                    'le': ['PEN_TB013_TABELA_PRINCIPAL', 'AEX_TB002_ANALITICO', 'PEN_TB011_RELACIONA_VLR_REPASSADO',
                           'PEN_TB007_CARTEIRAS', 'PEN_TB001_OCORRENCIAS', 'PEN_TB003_STATUS_OCORRENCIA',
                           'PEN_TB002_OFICIOS'],
                    'grava': [('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Salvar a vinculação', 'funcao': 'salvar_vinculacao',
                    'texto': 'Grava uma linha para cada combinação de pendência e lançamento marcados, ou só a observação quando '
                             'não há valor repassado.',
                    'le': ['PEN_TB011_RELACIONA_VLR_REPASSADO'],
                    'grava': [('PEN_TB011_RELACIONA_VLR_REPASSADO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'vinculacoes', 'nome': 'Vinculações realizadas', 'icone': 'fa-list',
            'quando': 'Para conferir ou desfazer uma vinculação.',
            'etapas': [
                {
                    'titulo': 'Listar', 'funcao': 'listar_vinculacoes',
                    'texto': 'Junta cada vinculação com a pendência e o lançamento repassado. Os registros só com observação não '
                             'aparecem.',
                    'le': ['PEN_TB011_RELACIONA_VLR_REPASSADO', 'PEN_TB013_TABELA_PRINCIPAL', 'AEX_TB002_ANALITICO',
                           'PEN_TB007_CARTEIRAS', 'PEN_TB001_OCORRENCIAS', 'PEN_TB003_STATUS_OCORRENCIA',
                           'PEN_TB002_OFICIOS'],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'excluir_vinculacao',
                    'texto': 'Apaga a vinculação do banco. A pendência e o lançamento não mudam.',
                    'le': ['PEN_TB011_RELACIONA_VLR_REPASSADO'],
                    'grava': [('PEN_TB011_RELACIONA_VLR_REPASSADO', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
