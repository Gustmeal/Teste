# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Faturamento - Análise de Ocorrências (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_analise_ocorrencias',
    'nome': 'Análise de Ocorrências',
    'icone': 'fa-chart-line',
    'endpoint_voltar': 'sumov.analise_ocorrencias',
    'resumo': (
        'Classifica as ocorrências do SMART como faturáveis ou não, leva a decisão para a tabela de faturamento e monta a '
        'tabela final com a tarifa.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: a decisão passa por três tabelas permanentes, uma '
        'a cada botão.'
    ),

    'descricoes': {'ENTRADA': 'Chegam prontas de outros sistemas ou cargas. A tela só completa a análise.'},

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/models/ocorrencias_faturamento.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/faturamento/analise-ocorrencias', '/faturamento/teste-duplicidade']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'MOV_TB039_SMART_OCORRENCIAS_ANALISAR', 'categoria': 'ENTRADA', 'titulo': 'Ocorrências a analisar',
            'guarda': 'As ocorrências do SMART com a justificativa e, depois da análise, a decisão e o mês do faturamento.',
            'origem': 'Carga externa. A tela não inclui linhas.',
            'quando': 'A carga traz as ocorrências; a tela preenche a decisão e o mês.',
            'uso': 'Alimenta as listas de pendentes e de analisadas, e é a origem da sincronização.',
            'obs': 'ID_FATURAMENTO vazio = pendente, 1 = faturar, 0 = não faturar.',
        },

        {
            'nome': 'MOV_TB034_SMART_FATURAMENTO', 'categoria': 'ENTRADA', 'titulo': 'Faturamento do SMART',
            'guarda': 'As ocorrências do faturamento, com a decisão, o mês e a observação.',
            'origem': 'As linhas chegam por carga externa; a tela atualiza a decisão, o mês e a observação.',
            'quando': 'No botão Atualizar Ocorrências e na edição pelo Teste de Duplicidade.',
            'uso': 'É pesquisada em busca de duplicidade e fornece as linhas da tabela final.',
            'obs': 'A sincronização tem duas etapas: primeiro as faturáveis, depois as não faturáveis.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'MOV_TB035_SMART_FATURAMENTO_FINAL', 'categoria': 'RESULTADO', 'titulo': 'Faturamento final',
            'guarda': 'As ocorrências faturáveis com o valor da tarifa.',
            'origem': 'Copiadas da MOV_TB034 pelo botão Inserir na Tabela Final.',
            'quando': 'A cada clique no botão. As linhas novas são somadas às existentes.',
            'uso': 'É o resultado final do faturamento.',
            'obs': 'A tarifa (258,66) está escrita no código. Cada clique copia todas as faturáveis com mês preenchido, sem '
                   'conferir se já foram inseridas antes.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'Ao analisar, editar, sincronizar e inserir na tabela final.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'analisar', 'nome': 'Analisar', 'icone': 'fa-search',
            'quando': 'Quando há ocorrências novas do SMART.',
            'etapas': [
                {
                    'titulo': 'Ver pendentes e analisadas', 'funcao': 'analise_ocorrencias',
                    'texto': 'Separa as ocorrências sem decisão das já analisadas que ainda não foram sincronizadas.',
                    'le': ['MOV_TB039_SMART_OCORRENCIAS_ANALISAR', 'MOV_TB034_SMART_FATURAMENTO'],
                },
                {
                    'titulo': 'Decidir', 'funcao': 'analisar_ocorrencia',
                    'texto': 'Marca se a ocorrência é faturável e em qual mês.',
                    'le': ['MOV_TB039_SMART_OCORRENCIAS_ANALISAR'],
                    'grava': [('MOV_TB039_SMART_OCORRENCIAS_ANALISAR', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Corrigir a decisão', 'funcao': 'editar_ocorrencia',
                    'texto': 'Altera a análise de uma ocorrência que ainda não foi sincronizada.',
                    'le': ['MOV_TB039_SMART_OCORRENCIAS_ANALISAR'],
                    'grava': [('MOV_TB039_SMART_OCORRENCIAS_ANALISAR', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Exportar', 'funcao': 'exportar_excel_ocorrencias',
                    'texto': 'Gera o Excel das ocorrências.',
                    'le': ['MOV_TB039_SMART_OCORRENCIAS_ANALISAR'],
                },
            ],
        },
        {
            'id': 'faturar', 'nome': 'Faturar', 'icone': 'fa-file-invoice-dollar',
            'quando': 'Depois de concluir a análise.',
            'etapas': [
                {
                    'titulo': 'Atualizar ocorrências', 'funcao': 'atualizar_ocorrencias_faturamento',
                    'texto': 'Leva a decisão e o mês para a tabela de faturamento. As sincronizadas saem da lista de analisadas.',
                    'le': ['MOV_TB039_SMART_OCORRENCIAS_ANALISAR'],
                    'grava': [('MOV_TB034_SMART_FATURAMENTO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Testar duplicidade', 'funcao': 'teste_duplicidade_faturamento',
                    'texto': 'Procura ocorrências repetidas no faturamento.',
                    'le': ['MOV_TB034_SMART_FATURAMENTO'],
                },
                {
                    'titulo': 'Corrigir a repetida', 'funcao': 'editar_faturamento_duplicidade',
                    'texto': 'Altera a decisão, o mês ou a observação do registro repetido.',
                    'le': ['MOV_TB034_SMART_FATURAMENTO'],
                    'grava': [('MOV_TB034_SMART_FATURAMENTO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Inserir na tabela final', 'funcao': 'inserir_tabela_final_faturamento',
                    'texto': 'Copia as faturáveis com mês preenchido e aplica a tarifa.',
                    'le': ['MOV_TB034_SMART_FATURAMENTO', 'MOV_TB035_SMART_FATURAMENTO_FINAL'],
                    'grava': [('MOV_TB035_SMART_FATURAMENTO_FINAL', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
