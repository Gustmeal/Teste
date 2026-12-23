# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Códigos Contábeis (PDG): XML (SIEST), Demonstrativos
e DRE vs Item Orçamentário.

Colunas, tipos, chaves, linhas e datas são lidos ao vivo do SQL Server
(ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'codigos_contabeis',
    'nome': 'Códigos Contábeis',
    'icone': 'fa-calculator',
    'endpoint_voltar': 'codigo_contabil.index',
    'resumo': (
        'Três frentes no mesmo aplicativo: a vinculação dos itens do SISCOR aos códigos do PDG, os demonstrativos '
        'contábeis calculados a partir do balancete e a posição de cada item orçamentário na DRE.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: o cálculo dos demonstrativos é feito direto na '
        'tabela de resultado.'
    ),

    'arquivos': [
        'app/routes/codigo_contabil_routes.py',
        'app/routes/vinculacao_routes.py',
        'app/routes/vinculacao_dre_routes.py',
        'app/routes/demonstrativo_routes.py',
        'app/models/codigo_contabil.py',
        'app/models/vinculacao.py',
        'app/models/vinculacao_dre.py',
        'app/models/demonstrativo.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'COR_TB012_BALANCETE', 'categoria': 'ENTRADA', 'titulo': 'Balancete',
            'guarda': 'O saldo atual e a movimentação de cada conta contábil, por data de referência.',
            'origem': 'Carga externa. O aplicativo só lê.',
            'quando': 'Já precisa estar carregada para a data escolhida antes de executar a rotina de demonstrativos.',
            'uso': 'É de onde saem os valores. Os balanços (BP) usam o saldo atual. A DRE e a DVA usam a movimentação.',
        },
        {
            'nome': 'COR_TB003_DESCRICAO_ITENS_SISCOR', 'categoria': 'ENTRADA', 'titulo': 'Itens do SISCOR',
            'guarda': 'O código e a descrição de cada item orçamentário do SISCOR.',
            'origem': 'Carga externa. O aplicativo só lê.',
            'quando': 'Consultada ao abrir e ao salvar as vinculações do XML (SIEST).',
            'uso': 'Monta a lista de itens para vincular e mostra a descrição na listagem.',
            'obs': 'Uma vinculação cujo item não existe aqui não aparece na listagem.',
        },
        {
            'nome': 'COR_TB004_VISAO_ECONOMICA_SISCOR', 'categoria': 'ENTRADA', 'titulo': 'Visão econômica do SISCOR',
            'guarda': 'A previsão orçamentária por item, unidade, fase e data.',
            'origem': 'Carga externa. O aplicativo só lê.',
            'quando': 'Consultada ao abrir o formulário da DRE vs Item Orçamentário.',
            'uso': 'Aqui serve só para listar os itens disponíveis. Os valores não são usados neste aplicativo.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'COR_TB008_PDG_ITEM_CONTA_SUCOR', 'categoria': 'CADASTRO', 'titulo': 'Item do SISCOR x código do PDG',
            'guarda': 'A ligação entre um item do SISCOR e um código contábil em cada ano, com o arquivo a que pertence.',
            'origem': 'Tela Vinculação, no XML (SIEST).',
            'quando': 'Gravada ao criar, editar ou excluir uma vinculação. A exclusão apaga a linha de vez.',
            'uso': 'Diz em qual código do PDG entra cada item do orçamento.',
            'obs': 'Item, código e ano formam a chave. Para trocar um deles é preciso excluir e criar outra vinculação.',
        },
        {
            'nome': 'COR_DEM_TB003_CONTA_DEMONSTRATIVO', 'categoria': 'CADASTRO', 'titulo': 'Conta x linha dos demonstrativos',
            'guarda': 'Para cada conta contábil, a linha dela em cada um dos cinco demonstrativos.',
            'origem': 'Tela Demonstrativos, em Nova vinculação e Editar.',
            'quando': 'Gravada ao criar ou editar uma vinculação. Excluir não apaga a conta: só limpa as cinco colunas.',
            'uso': 'É o que leva o valor de cada conta do balancete para a linha certa do demonstrativo.',
        },
        {
            'nome': 'COR_TB024_VINCULO_DRE_ITEM', 'categoria': 'CADASTRO', 'titulo': 'Item orçamentário na DRE',
            'guarda': 'A posição de cada item na DRE (níveis 1 e 2), em quais subtotais ele entra e o sinal.',
            'origem': 'Tela DRE vs Item Orçamentário.',
            'quando': 'Gravada ao criar, editar ou excluir uma vinculação. A exclusão apaga a linha de vez.',
            'uso': 'Define como o orçamento é organizado no formato da DRE.',
            'obs': 'Cada item só pode ter uma vinculação. A ordem é copiada de outro item do mesmo nível 2. Se o nível 2 '
                   'for novo, a ordem fica 0.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'COR_TB010_PDG_CODIGOS_CONTABEIS', 'categoria': 'PARAMETRO', 'titulo': 'Códigos contábeis do PDG',
            'guarda': 'Os códigos do PDG de cada ano, com descrição, quebra, rubrica e indicador de totalização.',
            'origem': 'Tela de códigos contábeis deste aplicativo.',
            'quando': 'Gravada ao criar, editar ou excluir um código. A exclusão apaga a linha de vez.',
            'uso': 'Monta a lista de códigos e a de arquivos (coluna NO_QUEBRA) na vinculação do XML (SIEST).',
            'obs': 'A página inicial do aplicativo não tem botão para a tela de códigos. Se o código ou o ano mudar na '
                   'edição, a linha antiga é apagada e outra é criada.',
        },
        {
            'nome': 'COR_DEM_TB001_CODIGOS', 'categoria': 'PARAMETRO', 'titulo': 'Lista de demonstrativos',
            'guarda': 'O código e o nome dos demonstrativos: BP Gerencial, BP Resumida, DRE Gerencial, DRE Resumida e DVA '
                      'Gerencial.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada no formulário de vinculação e na rotina.',
            'uso': 'Identifica o demonstrativo em cada linha do resultado.',
        },
        {
            'nome': 'COR_DEM_TB002_ESTRUTURA', 'categoria': 'PARAMETRO', 'titulo': 'Linhas de cada demonstrativo',
            'guarda': 'A ordem e o nome das linhas de cada demonstrativo.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada no formulário de vinculação, na listagem e na rotina.',
            'uso': 'Monta as opções de linha do formulário e o esqueleto do demonstrativo calculado.',
            'obs': 'O mesmo número de ordem se repete em demonstrativos diferentes. A linha só é identificada pela ordem '
                   'junto com o código do demonstrativo.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'COR_DEM_TB004_DEMONSTRATIVOS', 'categoria': 'RESULTADO', 'titulo': 'Demonstrativos calculados',
            'guarda': 'O valor de cada linha dos demonstrativos em cada data de referência.',
            'origem': 'Tela Executar Rotina, em Demonstrativos.',
            'quando': 'A cada execução. Antes de gravar, a rotina apaga tudo o que existe para a data escolhida.',
            'uso': 'É a entrega do cálculo. Nenhuma tela do portal lê esta tabela: ela é consultada fora dele.',
            'obs': 'A rotina apaga os cinco demonstrativos da data, mesmo que só um tenha sido marcado. Para não perder '
                   'nenhum, marque todos na mesma execução.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada cadastro, edição e exclusão. A execução da rotina de demonstrativos não é registrada aqui.',
            'uso': 'Consulta em Logs de Auditoria.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'xml', 'nome': 'XML (SIEST)', 'icone': 'fa-link',
            'quando': 'A cada ano ou quando surge item ou código novo.',
            'etapas': [
                {'titulo': 'Cadastrar os códigos do PDG',
                 'texto': 'Informa código, ano, descrição e quebra. A rubrica é o próprio código sem os pontos.',
                 'funcao': 'novo_codigo',
                 'grava': [('COR_TB010_PDG_CODIGOS_CONTABEIS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Vincular o item do SISCOR ao código',
                 'texto': 'Escolhe o item, o código, o ano e o arquivo. A mesma combinação não pode ser gravada duas vezes.',
                 'funcao': 'nova_vinculacao',
                 'le': ['COR_TB003_DESCRICAO_ITENS_SISCOR', 'COR_TB010_PDG_CODIGOS_CONTABEIS'],
                 'grava': [('COR_TB008_PDG_ITEM_CONTA_SUCOR', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Consultar, editar ou excluir',
                 'texto': 'A lista filtra por ano, código, arquivo e item. A edição muda só o arquivo e a marca Arquivo 7.',
                 'funcao': 'editar_vinculacao',
                 'le': ['COR_TB008_PDG_ITEM_CONTA_SUCOR', 'COR_TB003_DESCRICAO_ITENS_SISCOR'],
                 'grava': [('COR_TB008_PDG_ITEM_CONTA_SUCOR', 'atualiza'), ('COR_TB008_PDG_ITEM_CONTA_SUCOR', 'apaga'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'demonstrativos', 'nome': 'Demonstrativos', 'icone': 'fa-chart-line',
            'quando': 'A vinculação, quando surge conta nova. A rotina, quando o balancete do mês é carregado.',
            'etapas': [
                {'titulo': 'Vincular a conta às linhas',
                 'texto': 'Escolhe a linha da conta em cada demonstrativo. Se a conta já existir, a vinculação dela é '
                          'atualizada.',
                 'funcao': 'novo_demonstrativo',
                 'le': ['COR_DEM_TB001_CODIGOS', 'COR_DEM_TB002_ESTRUTURA'],
                 'grava': [('COR_DEM_TB003_CONTA_DEMONSTRATIVO', 'grava'),
                           ('COR_DEM_TB003_CONTA_DEMONSTRATIVO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Escolher a data',
                 'texto': 'A tela sugere a data mais recente do balancete.',
                 'funcao': 'obter_data_referencia_mais_recente',
                 'le': ['COR_TB012_BALANCETE']},
                {'titulo': 'Limpar o resultado da data',
                 'texto': 'Apaga todos os demonstrativos já calculados para a data, inclusive os que não foram marcados.',
                 'funcao': 'executar_script_demonstrativos',
                 'grava': [('COR_DEM_TB004_DEMONSTRATIVOS', 'apaga')]},
                {'titulo': 'Calcular cada demonstrativo marcado',
                 'texto': 'Soma os valores do balancete por linha, com o sinal invertido onde o demonstrativo pede. Linhas '
                          'sem conta vinculada também são gravadas.',
                 'funcao': 'executar_bp_gerencial',
                 'le': ['COR_DEM_TB001_CODIGOS', 'COR_DEM_TB002_ESTRUTURA', 'COR_DEM_TB003_CONTA_DEMONSTRATIVO',
                        'COR_TB012_BALANCETE'],
                 'grava': [('COR_DEM_TB004_DEMONSTRATIVOS', 'grava')]},
                {'titulo': 'Ajustar totais e sinais',
                 'texto': 'Preenche totais do BP Resumida e do BP Gerencial e inverte o sinal de algumas linhas da DVA. Se '
                          'qualquer parte falhar, tudo é desfeito, inclusive a limpeza.',
                 'funcao': 'executar_bp_resumida',
                 'le': ['COR_DEM_TB004_DEMONSTRATIVOS'],
                 'grava': [('COR_DEM_TB004_DEMONSTRATIVOS', 'atualiza')]},
            ],
        },
        {
            'id': 'dre', 'nome': 'DRE vs Item Orçamentário', 'icone': 'fa-chart-pie',
            'quando': 'Quando surge um item orçamentário novo ou a posição dele na DRE muda.',
            'etapas': [
                {'titulo': 'Posicionar o item na DRE',
                 'texto': 'Escolhe o item, os níveis 1 e 2, os subtotais em que ele entra e o sinal.',
                 'funcao': 'nova_vinculacao',
                 'le': ['COR_TB004_VISAO_ECONOMICA_SISCOR', 'COR_TB024_VINCULO_DRE_ITEM'],
                 'grava': [('COR_TB024_VINCULO_DRE_ITEM', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Consultar, editar ou excluir',
                 'texto': 'A lista filtra por nível 1, nível 2 e item. Ao trocar o nível 2, a ordem acompanha.',
                 'funcao': 'editar_vinculacao',
                 'le': ['COR_TB024_VINCULO_DRE_ITEM', 'COR_TB004_VISAO_ECONOMICA_SISCOR'],
                 'grava': [('COR_TB024_VINCULO_DRE_ITEM', 'atualiza'), ('COR_TB024_VINCULO_DRE_ITEM', 'apaga'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
    ],
}
