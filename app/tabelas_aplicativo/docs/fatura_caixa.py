# -*- coding: utf-8 -*-
"""
Documentação das tabelas da Fatura Caixa: carga do arquivo de prêmios da Caixa
Seguradora, consulta e geração do arquivo final para o SISSEG.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'fatura_caixa',
    'nome': 'Fatura Caixa',
    'icone': 'fa-file-invoice-dollar',
    'endpoint_voltar': 'fatura_caixa.index',
    'resumo': (
        'Do arquivo de prêmios da Caixa Seguradora até o Excel que vai para o SISSEG. O portal guarda os registros de cada '
        'arquivo e, com a referência escolhida, gera o arquivo final.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: o arquivo TXT é gravado direto na tabela final.'
    ),

    'arquivos': [
        'app/routes/fatura_caixa_routes.py',
        'app/models/fatura_caixa.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Cadastro ----------------
        {
            'nome': 'SEG_TB002_FATURA_CAIXA', 'categoria': 'CADASTRO', 'titulo': 'Prêmios da Caixa Seguradora',
            'guarda': 'Cada prêmio de seguro do arquivo, com contrato, produto, tipo (MIP ou DIF), referência, valor e IOF.',
            'origem': 'Arquivo TXT CNT.GEA.MZ.BFC2.PREMIOS.EMGEA, lido da pasta de rede.',
            'quando': 'A cada carga. Os registros novos são somados aos que já existem.',
            'uso': 'Alimenta os totais da tela principal, o histórico de cargas, a consulta e o Excel da consulta.',
            'obs': 'Um arquivo já carregado não entra de novo. Registro com o mesmo contrato, sequência e início de referência '
                   'também é ignorado. As telas só mostram linhas com DELETED_AT vazio, e nenhuma tela do portal preenche esse '
                   'campo.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'SEG_TB001_ARQUIVO_FINAL_TI', 'categoria': 'VIEW', 'titulo': 'Arquivo final para a TI',
            'guarda': 'Os prêmios de MIP e DFI, os atrasos e a remuneração por contrato e referência.',
            'quando': 'Lida ao abrir a tela Exportar Arquivo Final TI e ao gerar o arquivo.',
            'uso': 'Fornece as referências da lista e as linhas do Excel que vai para o SISSEG.',
            'obs': 'O nome segue o padrão de tabela (TB), mas o código a trata como view. O portal só lê, nunca grava.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada carga, com sucesso ou erro, e a cada exportação da consulta.',
            'uso': 'Consulta em Logs de Auditoria.',
            'obs': 'Gerar o arquivo final e abrir o chamado não deixam registro aqui.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'carga', 'nome': 'Carregar o arquivo', 'icone': 'fa-file-import',
            'quando': 'Quando a Caixa Seguradora disponibiliza um novo arquivo na pasta de rede.',
            'etapas': [
                {'titulo': 'Encontrar o arquivo',
                 'texto': 'Procura na pasta de rede e escolhe o último pelo nome. Se ele já foi carregado, a carga para aqui.',
                 'funcao': 'processar_carga',
                 'le': ['SEG_TB002_FATURA_CAIXA']},
                {'titulo': 'Gravar os prêmios',
                 'texto': 'Lê linha a linha, pula os registros que já existem e grava os novos. Se algo falhar, nada é gravado.',
                 'funcao': 'importar_dados_txt',
                 'le': ['SEG_TB002_FATURA_CAIXA'],
                 'grava': [('SEG_TB002_FATURA_CAIXA', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'consulta', 'nome': 'Consultar os prêmios', 'icone': 'fa-search',
            'quando': 'Depois da carga, para conferir o que entrou.',
            'etapas': [
                {'titulo': 'Filtrar na tela',
                 'texto': 'Filtra por contrato, data da carga ou arquivo. Mostra 50 registros por página.',
                 'funcao': 'consulta',
                 'le': ['SEG_TB002_FATURA_CAIXA']},
                {'titulo': 'Exportar para Excel',
                 'texto': 'Leva para o Excel todos os registros do filtro, e não só os da página.',
                 'funcao': 'exportar',
                 'le': ['SEG_TB002_FATURA_CAIXA'],
                 'grava': [('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'final', 'nome': 'Gerar o arquivo final', 'icone': 'fa-file-export',
            'quando': 'Quando a referência estiver pronta para ir ao SISSEG.',
            'etapas': [
                {'titulo': 'Escolher a referência',
                 'texto': 'Lista as referências disponíveis, da mais recente para a mais antiga.',
                 'funcao': 'obter_referencias_arquivo_final',
                 'le': ['SEG_TB001_ARQUIVO_FINAL_TI']},
                {'titulo': 'Montar o Excel',
                 'texto': 'Busca as linhas da referência e completa o número do contrato para 12 dígitos, começando por 10. '
                          'Baixa o arquivo ou salva na pasta de rede.',
                 'funcao': 'obter_dados_arquivo_final',
                 'le': ['SEG_TB001_ARQUIVO_FINAL_TI']},
                {'titulo': 'Abrir o chamado, se escolhido',
                 'texto': 'Um navegador automático preenche o chamado no SISADE e anexa o arquivo. Nada disso é gravado no banco '
                          'do portal.',
                 'funcao': 'abrir_chamado_automatico'},
            ],
        },
    ],
}
