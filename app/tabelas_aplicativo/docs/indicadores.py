# -*- coding: utf-8 -*-
"""
Documentação das tabelas dos Indicadores: realizado mensal, indicadores por ano e
metas anuais.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'indicadores',
    'nome': 'Indicadores',
    'icone': 'fa-tachometer-alt',
    'endpoint_voltar': 'indicador.index',
    'resumo': (
        'Registro dos indicadores de desempenho: quais valem em cada ano, a meta de cada um e o valor realizado mês a mês.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: cada tela grava direto na sua tabela.'
    ),

    'arquivos': [
        'app/routes/indicador_routes.py',
        'app/models/indicador.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS
    # =================================================================
    'tabelas': [
        # ---------------- Cadastro ----------------
        {
            'nome': 'IND_TB002_INDICADORES_FORMULA_CALCULO', 'categoria': 'CADASTRO', 'titulo': 'Realizado mensal',
            'guarda': 'O valor de cada variável de cada indicador no mês, com a fonte e o responsável.',
            'origem': 'Formulário do Realizado Mensal. O código também prevê linhas com o responsável BDG, vindas de fora da tela.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Alimenta a lista e os filtros do Realizado Mensal.',
            'obs': 'A data de referência é sempre o último dia do mês. As linhas com responsável BDG não aparecem na lista, mas '
                   'contam como já existentes na hora de incluir.',
        },
        {
            'nome': 'IND_TB006_INDICADORES_ANO', 'categoria': 'CADASTRO', 'titulo': 'Indicadores do ano',
            'guarda': 'Os indicadores de cada ano, com ordem, descrição, dimensão, unidade, destinação e meta.',
            'origem': 'Formulário de Inclusão de Indicadores.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Alimenta a lista de indicadores por ano e as opções de dimensão e unidade de medida do próprio formulário.',
            'obs': 'Ano e ordem identificam o item e não mudam na edição. A exclusão apaga a linha.',
        },
        {
            'nome': 'IND_TB005_METAS_ANUAIS', 'categoria': 'CADASTRO', 'titulo': 'Metas anuais',
            'guarda': 'O valor da meta por ano, indicador e variável.',
            'origem': 'Formulário de Metas Anuais.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Alimenta a lista de metas, os filtros e as opções do formulário.',
            'obs': 'Pela tela a variável é sempre 1, ou seja, uma meta por indicador em cada ano. O portal não compara esta '
                   'tabela com a meta digitada na IND_TB006.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'IND_TB003_COD_INDICADORES', 'categoria': 'PARAMETRO', 'titulo': 'Códigos dos indicadores',
            'guarda': 'Código, sigla, descrição e quantidade de variáveis de cada indicador.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir e salvar o Realizado Mensal e ao editar metas.',
            'uso': 'Monta a lista de indicadores e liga a sigla ao código usado para achar as variáveis.',
        },
        {
            'nome': 'IND_TB004_VARIAVEIS', 'categoria': 'PARAMETRO', 'titulo': 'Variáveis de cada indicador',
            'guarda': 'As variáveis que compõem cada indicador, com nome e fonte.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao escolher o indicador, ao salvar o realizado e ao editar metas.',
            'uso': 'Define quais campos aparecem no formulário e quais valores ainda faltam no mês.',
            'obs': 'Se uma variável nova é cadastrada depois, a tela permite incluir só o valor que falta.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e a descrição da ação.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
            'obs': 'Neste aplicativo o registro não guarda os valores antes e depois.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # O FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'realizado', 'nome': 'Realizado Mensal', 'icone': 'fa-calculator',
            'quando': 'Todo mês, quando os valores ficam prontos.',
            'etapas': [
                {
                    'titulo': 'Escolher indicador e mês', 'funcao': 'get_variaveis',
                    'texto': 'Busca as variáveis do indicador e confere quais já têm valor naquele mês.',
                    'le': ['IND_TB003_COD_INDICADORES', 'IND_TB004_VARIAVEIS', 'IND_TB002_INDICADORES_FORMULA_CALCULO'],
                },
                {
                    'titulo': 'Gravar os valores', 'funcao': 'novo',
                    'texto': 'Grava uma linha por variável. Se o mês já tem parte dos valores, inclui só os que faltam; se está '
                             'completo, não grava.',
                    'le': ['IND_TB003_COD_INDICADORES', 'IND_TB004_VARIAVEIS', 'IND_TB002_INDICADORES_FORMULA_CALCULO'],
                    'grava': [('IND_TB002_INDICADORES_FORMULA_CALCULO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Consultar', 'funcao': 'formulas',
                    'texto': 'Lista os valores agrupados por data e indicador, com filtros.',
                    'le': ['IND_TB002_INDICADORES_FORMULA_CALCULO'],
                },
                {
                    'titulo': 'Corrigir', 'funcao': 'atualizar',
                    'texto': 'Atualiza só as variáveis cujo valor mudou e troca o responsável por quem editou.',
                    'le': ['IND_TB002_INDICADORES_FORMULA_CALCULO'],
                    'grava': [('IND_TB002_INDICADORES_FORMULA_CALCULO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'excluir',
                    'texto': 'Apaga todas as variáveis do indicador naquela data.',
                    'le': ['IND_TB002_INDICADORES_FORMULA_CALCULO'],
                    'grava': [('IND_TB002_INDICADORES_FORMULA_CALCULO', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'itens', 'nome': 'Inclusão de Indicadores', 'icone': 'fa-list-alt',
            'quando': 'No início do ano ou quando um indicador muda.',
            'etapas': [
                {
                    'titulo': 'Sugerir a ordem', 'funcao': 'proxima_ordem',
                    'texto': 'Ao escolher o ano, busca a maior ordem e sugere a seguinte.',
                    'le': ['IND_TB006_INDICADORES_ANO'],
                },
                {
                    'titulo': 'Incluir', 'funcao': 'novo_item',
                    'texto': 'Confere se a ordem já existe no ano e grava o indicador.',
                    'le': ['IND_TB006_INDICADORES_ANO'],
                    'grava': [('IND_TB006_INDICADORES_ANO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Editar', 'funcao': 'editar_item',
                    'texto': 'Atualiza os dados do indicador.',
                    'le': ['IND_TB006_INDICADORES_ANO'],
                    'grava': [('IND_TB006_INDICADORES_ANO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'excluir_item',
                    'texto': 'Apaga o indicador do ano.',
                    'le': ['IND_TB006_INDICADORES_ANO'],
                    'grava': [('IND_TB006_INDICADORES_ANO', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'metas', 'nome': 'Metas Anuais', 'icone': 'fa-bullseye',
            'quando': 'Quando as metas do ano são definidas.',
            'etapas': [
                {
                    'titulo': 'Consultar', 'funcao': 'metas',
                    'texto': 'Lista as metas com filtro de ano e indicador.',
                    'le': ['IND_TB005_METAS_ANUAIS'],
                },
                {
                    'titulo': 'Incluir', 'funcao': 'nova_meta',
                    'texto': 'Oferece os indicadores e as variáveis que já têm meta. Se não houver nenhuma, usa a lista de códigos. '
                             'Grava se ainda não existe meta para o indicador no ano.',
                    'le': ['IND_TB005_METAS_ANUAIS', 'IND_TB003_COD_INDICADORES'],
                    'grava': [('IND_TB005_METAS_ANUAIS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Editar', 'funcao': 'editar_meta',
                    'texto': 'Atualiza a variável e o valor da meta.',
                    'le': ['IND_TB005_METAS_ANUAIS', 'IND_TB003_COD_INDICADORES', 'IND_TB004_VARIAVEIS'],
                    'grava': [('IND_TB005_METAS_ANUAIS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'excluir_meta',
                    'texto': 'Apaga a meta.',
                    'le': ['IND_TB005_METAS_ANUAIS'],
                    'grava': [('IND_TB005_METAS_ANUAIS', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
