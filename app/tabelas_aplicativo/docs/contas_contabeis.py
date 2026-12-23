# -*- coding: utf-8 -*-
"""
Documentação das tabelas do FCO (blueprint contas_contabeis).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'contas_contabeis',
    'nome': 'FCO',
    'icone': 'fa-balance-scale',
    'endpoint_voltar': 'contas_contabeis.index',
    'resumo': (
        'Das vinculações de contas e linhas até o FCO do mês conferido e guardado. O cálculo é feito por views do '
        'SQL Server: o aplicativo cuida das vinculações, mostra a prévia e guarda o resultado no histórico.'
    ),
    'nota_sem_temporarias': (
        'O FCO não usa tabelas temporárias nem de transição. Enquanto o mês está em prévia, os valores vêm das views '
        'e só viram registro quando alguém clica em Guardar FCO.'
    ),

    'arquivos': [
        'app/routes/contas_contabeis_routes.py',
        'app/auth/decorators.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'COR_TB012_BALANCETE', 'categoria': 'ENTRADA', 'titulo': 'Balancete',
            'guarda': 'As contas contábeis do balancete, por data de referência.',
            'origem': 'Carga externa. O FCO só lê.',
            'quando': 'Já precisa estar carregada antes de incluir uma conta nova nas vinculações.',
            'uso': 'É a lista oficial de contas: uma conta só pode ser incluída nas vinculações se existir aqui e não '
                   'estiver excluída (DELETED_AT vazio).',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'COR_TB031_FCO_CONTAS_CONTABEIS', 'categoria': 'CADASTRO', 'titulo': 'Conta x linha do FCO',
            'guarda': 'Cada conta contábil com o tipo de pessoa e a linha do FCO a que ela pertence.',
            'origem': 'Tela Vinculação SISGEA X BALANCETE.',
            'quando': 'Gravada ao vincular, editar ou incluir uma conta.',
            'uso': 'Define em qual linha do FCO entra o saldo de cada conta.',
        },
        {
            'nome': 'COR_TB037_FCO_LINHAS_SISGEA', 'categoria': 'CADASTRO', 'titulo': 'Linha do FCO x campo do SISGEA',
            'guarda': 'As linhas de cada item do FCO e o campo do SISGEA que alimenta cada uma.',
            'origem': 'Tela Vinculação SISGEA X FCO.',
            'quando': 'Gravada ao vincular, editar ou incluir uma linha.',
            'uso': 'Diz de qual campo do SISGEA sai o valor da linha. Também dá o nome das linhas na vinculação '
                   'FCO X BALANCETE.',
            'obs': 'O portal trata esta tabela como sem chave: para editar, procura a linha pelos quatro valores '
                   'originais.',
        },
        {
            'nome': 'COR_TB041_FCO_VINC_ITEM_LINHA_CONTA', 'categoria': 'CADASTRO',
            'titulo': 'Agrupamento, item, linha e conta',
            'guarda': 'A conta contábil de cada combinação de agrupamento, item e linha do FCO.',
            'origem': 'Tela Vinculação FCO X BALANCETE.',
            'quando': 'Gravada ao incluir ou editar um vínculo.',
            'uso': 'Liga o FCO ao balancete, conta por conta.',
            'obs': 'A tela mostra e altera somente o item 80. Os vínculos de outros itens, se existirem, não aparecem '
                   'nela.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'COR_TB030_FCO_ITENS', 'categoria': 'PARAMETRO', 'titulo': 'Linhas da análise do FCO',
            'guarda': 'O código e a descrição das linhas usadas na análise SISGEA X BALANCETE.',
            'origem': 'Mantida fora do aplicativo. O FCO só lê.',
            'quando': 'Consultada ao abrir e ao salvar a vinculação de contas.',
            'uso': 'Monta a lista de linhas para vincular a conta e impede gravar uma linha que não existe.',
        },
        {
            'nome': 'COR_TB034_FCO_AGRUPAMENTO_CONTABIL', 'categoria': 'PARAMETRO', 'titulo': 'Agrupamentos contábeis',
            'guarda': 'O código do agrupamento no SISGEA e a descrição no SISCONT.',
            'origem': 'Mantida fora do aplicativo. O FCO só lê.',
            'quando': 'Consultada na vinculação FCO X BALANCETE.',
            'uso': 'Monta a lista de agrupamentos e valida o código antes de gravar.',
        },
        {
            'nome': 'COR_TB036_FCO_ITENS_SISGEA', 'categoria': 'PARAMETRO', 'titulo': 'Itens do FCO',
            'guarda': 'O código e o nome de cada item do FCO.',
            'origem': 'Mantida fora do aplicativo. O FCO só lê.',
            'quando': 'Consultada nas vinculações SISGEA X FCO e FCO X BALANCETE.',
            'uso': 'Dá o nome dos itens e valida o código antes de gravar.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'COR_VW014_FCO_CAMPOS_SISGEA', 'categoria': 'VIEW', 'titulo': 'Campos do SISGEA',
            'guarda': 'A lista de campos do SISGEA que podem ser vinculados a uma linha.',
            'quando': 'Consultada ao abrir e ao salvar a vinculação SISGEA X FCO.',
            'uso': 'Monta a lista de campos e impede gravar um campo que não existe.',
        },
        {
            'nome': 'COR_VW004_FCO_VALORES_MES', 'categoria': 'VIEW', 'titulo': 'Prévia SISGEA X BALANCETE',
            'guarda': 'O valor do SISGEA e o do balancete em cada linha do FCO e tipo de pessoa, só do mês mais recente.',
            'quando': 'Lida uma única vez cada vez que a tela abre, porque é uma view pesada.',
            'uso': 'É a prévia do mês e a origem do que vai para a COR_TB032.',
            'obs': 'ID_PREVIA diferente de 0 indica linha ainda em prévia. O FCO só pode ser guardado quando todas '
                   'estiverem com 0.',
        },
        {
            'nome': 'COR_VW013_FCO_CONCILIACAO_FCOxSISGEA', 'categoria': 'VIEW', 'titulo': 'Prévia SISGEA X FCO',
            'guarda': 'O valor do FCO, o valor operacional do SISGEA e a diferença, por item, linha e agrupamento.',
            'quando': 'Lida ao abrir a conciliação SISGEA X FCO.',
            'uso': 'É a prévia dessa conciliação e a origem do que vai para a COR_TB042.',
        },
        {
            'nome': 'COR_VW021_FCO_CONCILIACAO_FCOxBALANCETE', 'categoria': 'VIEW', 'titulo': 'Conciliação FCO X BALANCETE',
            'guarda': 'O saldo contábil, o valor do FCO e a diferença, por conta, agrupamento e linha.',
            'quando': 'Lida ao abrir ou exportar a conciliação FCO X BALANCETE.',
            'uso': 'Mostra onde o FCO não bate com o balancete. Esta conciliação não tem histórico guardado.',
        },
        {
            'nome': 'COR_VW007_FCO_MONTAGEM_SISGEA_PREVIA', 'categoria': 'VIEW', 'titulo': 'FCO montado, mês em prévia',
            'guarda': 'O FCO montado como no SISGEA: agrupamento, item, linha, evento, débito e crédito.',
            'quando': 'Lida ao abrir ou exportar o relatório FCO Prévia.',
            'uso': 'Alimenta o relatório FCO Prévia.',
        },
        {
            'nome': 'COR_VW008_FCO_MONTAGEM_SISGEA_HISTORICO', 'categoria': 'VIEW', 'titulo': 'FCO montado, meses anteriores',
            'guarda': 'A mesma montagem da prévia, para os meses anteriores.',
            'quando': 'Lida ao abrir ou exportar o relatório FCO Histórico, já filtrada pela data escolhida.',
            'uso': 'Alimenta o relatório FCO Histórico.',
        },
        {
            'nome': 'COR_VW009_FCO_AUDITORIA_SD_OPER_ZERO', 'categoria': 'VIEW', 'titulo': 'Auditoria: saldo operacional zero',
            'guarda': 'Contratos com saldo devedor operacional zerado e o valor deles no FCO.',
            'quando': 'Lida ao abrir ou exportar o relatório SD OPER ZERO.',
            'uso': 'Aponta contratos para conferência.',
        },
        {
            'nome': 'COR_VW010_FCO_AUDITORIA_BAIXA_NAO_MARCADA_EVOLUCAO', 'categoria': 'VIEW',
            'titulo': 'Auditoria: baixa não marcada',
            'guarda': 'Contratos com baixa a prejuízo não marcada na evolução.',
            'quando': 'Lida ao abrir ou exportar o relatório Baixa Não Marcada (Evolução).',
            'uso': 'Aponta contratos para conferência.',
        },
        {
            'nome': 'COR_VW018_FCO_AUDITORIA_CTR_SEM_CRITERIO_NO_OPERACIONAL', 'categoria': 'VIEW',
            'titulo': 'Auditoria: sem critério no operacional',
            'guarda': 'Contratos sem critério no operacional, com o saldo contábil líquido no FCO e na evolução.',
            'quando': 'Lida ao abrir ou exportar o relatório Contratos sem Critério no Operacional.',
            'uso': 'Aponta contratos para conferência.',
        },
        {
            'nome': 'COR_VW019_FCO_AUDITORIA_CTR_NAO_ESTAO_FCO', 'categoria': 'VIEW', 'titulo': 'Auditoria: fora do FCO',
            'guarda': 'Contratos que não estão no FCO, com os saldos e o bloco deles.',
            'quando': 'Lida ao abrir ou exportar o relatório Contratos que Não Estão no FCO.',
            'uso': 'Aponta contratos para conferência.',
        },
        {
            'nome': 'COR_VW020_FCO_AUDITORIA_DIFERENCA_VALORES', 'categoria': 'VIEW', 'titulo': 'Auditoria: diferença de valores',
            'guarda': 'Contratos com valor diferente entre o FCO e o SISGEA, por linha.',
            'quando': 'Lida ao abrir ou exportar o relatório Diferença de Valores.',
            'uso': 'Aponta contratos para conferência.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'COR_TB032_FCO_DIFERENCAS', 'categoria': 'RESULTADO', 'titulo': 'Histórico SISGEA X BALANCETE',
            'guarda': 'O FCO guardado de cada mês: valor do SISGEA, do balancete e a diferença, por linha e tipo de pessoa.',
            'origem': 'Botão Guardar FCO, a partir da COR_VW004.',
            'quando': 'Uma vez por mês, quando nenhuma linha está mais em prévia. Se a data já existir, só substitui com '
                      'confirmação.',
            'uso': 'É a origem da visão Histórico. Se a data da prévia já está aqui, a tela esconde a prévia até chegar o '
                   'mês seguinte.',
            'obs': 'A diferença é gravada arredondada, sem centavos. Se a linha 1 (total) vier sem valor de balancete, o '
                   'portal preenche com a soma das outras linhas.',
        },
        {
            'nome': 'COR_TB042_FCO_CONCILIACAO_FCOxSISGEA', 'categoria': 'RESULTADO', 'titulo': 'Histórico SISGEA X FCO',
            'guarda': 'A conciliação SISGEA X FCO guardada de cada mês, igual à view.',
            'origem': 'Botão Guardar FCO, cópia direta da COR_VW013.',
            'quando': 'Uma vez por mês. Uma data já guardada não pode ser substituída pela tela.',
            'uso': 'É a origem da visão Histórico dessa conciliação e o que esconde a prévia já guardada.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada vinculação salva, FCO guardado e exportação para Excel.',
            'uso': 'Consulta em Logs de Auditoria.',
        },
        {
            'nome': 'APK_TB005_PERMISSOES_SISTEMA', 'categoria': 'APOIO', 'titulo': 'Permissão de acesso',
            'guarda': 'Quais usuários podem entrar em cada aplicativo.',
            'origem': 'Gerenciar Usuários.',
            'quando': 'Consultada ao abrir qualquer tela do FCO.',
            'uso': 'Libera ou bloqueia a entrada no aplicativo.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'vinculacoes', 'nome': 'Fazer as vinculações', 'icone': 'fa-link',
            'quando': 'Quando surge conta, linha ou campo novo. As três telas ficam em Vinculações.',
            'etapas': [
                {'titulo': 'SISGEA X BALANCETE: conta e linha',
                 'texto': 'Escolhe a linha do FCO e o tipo de pessoa de cada conta. Conta nova só entra se existir no '
                          'balancete. O histórico só serve para sugerir os tipos de pessoa.',
                 'funcao': 'vinculacao_salvar',
                 'le': ['COR_TB030_FCO_ITENS', 'COR_TB012_BALANCETE', 'COR_TB032_FCO_DIFERENCAS'],
                 'grava': [('COR_TB031_FCO_CONTAS_CONTABEIS', 'grava'), ('COR_TB031_FCO_CONTAS_CONTABEIS', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'SISGEA X FCO: linha e campo do SISGEA',
                 'texto': 'Escolhe o campo do SISGEA que alimenta cada linha do FCO.',
                 'funcao': 'vinculacao_fco_salvar',
                 'le': ['COR_VW014_FCO_CAMPOS_SISGEA', 'COR_TB036_FCO_ITENS_SISGEA'],
                 'grava': [('COR_TB037_FCO_LINHAS_SISGEA', 'grava'), ('COR_TB037_FCO_LINHAS_SISGEA', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'FCO X BALANCETE: agrupamento, linha e conta',
                 'texto': 'Liga cada agrupamento e linha do item 80 a uma conta do balancete. Todos os códigos são '
                          'conferidos antes de gravar.',
                 'funcao': 'vinculacao_fco_balancete_salvar',
                 'le': ['COR_TB034_FCO_AGRUPAMENTO_CONTABIL', 'COR_TB036_FCO_ITENS_SISGEA', 'COR_TB037_FCO_LINHAS_SISGEA',
                        'COR_TB012_BALANCETE'],
                 'grava': [('COR_TB041_FCO_VINC_ITEM_LINHA_CONTA', 'grava'),
                           ('COR_TB041_FCO_VINC_ITEM_LINHA_CONTA', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'sisgea_balancete', 'nome': 'Conciliar SISGEA X BALANCETE', 'icone': 'fa-balance-scale',
            'quando': 'Todo mês, quando a prévia chega.',
            'etapas': [
                {'titulo': 'Ver se a prévia é de um mês novo',
                 'texto': 'Compara a data da view com as datas já guardadas. Se a data já está no histórico, a prévia fica '
                          'escondida.',
                 'funcao': '_status_previa',
                 'le': ['COR_VW004_FCO_VALORES_MES', 'COR_TB032_FCO_DIFERENCAS']},
                {'titulo': 'Analisar as diferenças',
                 'texto': 'Soma os tipos de pessoa escolhidos e mostra SISGEA, balancete e diferença por linha. A tela e o '
                          'Excel usam os mesmos valores.',
                 'funcao': 'balancete',
                 'le': ['COR_VW004_FCO_VALORES_MES']},
                {'titulo': 'Guardar o FCO',
                 'texto': 'Só grava se todas as linhas estiverem com ID_PREVIA igual a 0, com data e sem repetição. Se a data '
                          'já existir e a substituição for confirmada, apaga a anterior na mesma operação.',
                 'funcao': 'balancete_guardar_fco',
                 'le': ['COR_VW004_FCO_VALORES_MES'],
                 'grava': [('COR_TB032_FCO_DIFERENCAS', 'apaga'), ('COR_TB032_FCO_DIFERENCAS', 'grava'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Consultar meses anteriores',
                 'texto': 'Na opção Histórico, a tela lê só a data escolhida.',
                 'funcao': '_ler_historico',
                 'le': ['COR_TB032_FCO_DIFERENCAS']},
            ],
        },
        {
            'id': 'sisgea_fco', 'nome': 'Conciliar SISGEA X FCO', 'icone': 'fa-exchange-alt',
            'quando': 'Todo mês, quando a prévia chega.',
            'etapas': [
                {'titulo': 'Ver a prévia',
                 'texto': 'A prévia só aparece se a data dela ainda não estiver no histórico. Mostra o valor do FCO, o do '
                          'SISGEA e a diferença por item e linha.',
                 'funcao': '_cf_status',
                 'le': ['COR_VW013_FCO_CONCILIACAO_FCOxSISGEA', 'COR_TB042_FCO_CONCILIACAO_FCOxSISGEA']},
                {'titulo': 'Guardar o FCO',
                 'texto': 'Copia a view inteira para o histórico, sem mudar nenhum valor. Se a data já foi guardada, a '
                          'gravação é recusada.',
                 'funcao': 'conciliacao_fco_guardar',
                 'le': ['COR_VW013_FCO_CONCILIACAO_FCOxSISGEA'],
                 'grava': [('COR_TB042_FCO_CONCILIACAO_FCOxSISGEA', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Consultar meses anteriores',
                 'texto': 'Na opção Histórico, a tela lê só a data escolhida.',
                 'funcao': '_cf_ler_historico',
                 'le': ['COR_TB042_FCO_CONCILIACAO_FCOxSISGEA']},
            ],
        },
        {
            'id': 'fco_balancete', 'nome': 'Conciliar FCO X BALANCETE', 'icone': 'fa-not-equal',
            'quando': 'A qualquer momento. É só consulta, não há o que guardar.',
            'etapas': [
                {'titulo': 'Comparar conta por conta',
                 'texto': 'A view é lida uma vez e os filtros de conta, agrupamento, linha e data são aplicados pelo portal.',
                 'funcao': '_fb_ler',
                 'le': ['COR_VW021_FCO_CONCILIACAO_FCOxBALANCETE']},
            ],
        },
        {
            'id': 'relatorios', 'nome': 'Emitir os relatórios', 'icone': 'fa-file-alt',
            'quando': 'A qualquer momento, em Relatórios FCO.',
            'etapas': [
                {'titulo': 'FCO Prévia',
                 'texto': 'Mostra o mês em prévia, agrupado por agrupamento e item, com exportação para Excel.',
                 'funcao': '_sisgea_carregar',
                 'le': ['COR_VW007_FCO_MONTAGEM_SISGEA_PREVIA']},
                {'titulo': 'FCO Histórico',
                 'texto': 'Primeiro busca as datas disponíveis e depois só a data escolhida.',
                 'funcao': '_sisgea_carregar',
                 'le': ['COR_VW008_FCO_MONTAGEM_SISGEA_HISTORICO']},
            ],
        },
        {
            'id': 'auditoria', 'nome': 'Auditar os contratos', 'icone': 'fa-search-dollar',
            'quando': 'A qualquer momento, em Auditoria. Os cinco relatórios só consultam e exportam para Excel.',
            'etapas': [
                {'titulo': 'Procurar contratos com problema',
                 'texto': 'Cada relatório tem a própria view. Filtros, páginas e somas são calculados no SQL Server.',
                 'funcao': 'auditoria_relatorio',
                 'le': ['COR_VW009_FCO_AUDITORIA_SD_OPER_ZERO', 'COR_VW010_FCO_AUDITORIA_BAIXA_NAO_MARCADA_EVOLUCAO',
                        'COR_VW018_FCO_AUDITORIA_CTR_SEM_CRITERIO_NO_OPERACIONAL',
                        'COR_VW019_FCO_AUDITORIA_CTR_NAO_ESTAO_FCO', 'COR_VW020_FCO_AUDITORIA_DIFERENCA_VALORES']},
            ],
        },
    ],
}
