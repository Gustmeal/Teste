# -*- coding: utf-8 -*-
"""
Documentação das tabelas do Título CVS: planilhas de resumo, origem e destino,
estoque, recebimentos, índices do dia 1 e extrato.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'titulo_cvs',
    'nome': 'Título CVS',
    'icone': 'fa-file-invoice',
    'endpoint_voltar': 'titulo_cvs.index',
    'resumo': (
        'Das planilhas de títulos até o extrato do mês. As telas recebem os dados, as views do SQL Server calculam juros e '
        'provisões e o portal grava o estoque, os índices e o extrato.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: o estoque, os índices e o extrato são gravados direto '
        'nas tabelas finais.'
    ),

    'arquivos': [
        'app/routes/titulo_cvs_routes.py',
        'app/models/titulo_cvs.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'FIN_TB014_INCORPORACOES_MES_CVS', 'categoria': 'ENTRADA', 'titulo': 'Incorporações do mês',
            'guarda': 'As incorporações de títulos, com tipo, histórico, período e valor.',
            'origem': 'Gravada fora do portal. O aplicativo só lê.',
            'quando': 'Precisa ter o mês carregado antes de processar o extrato.',
            'uso': 'Vira linhas do extrato no mês processado.',
            'obs': 'A tela do extrato mostra o total de linhas da tabela, e não só as do mês que será processado.',
        },
        {
            'nome': 'tblIndicadorEconomico', 'schema': 'dbo', 'banco': 'DBPRDINDICADORECONOMICO', 'categoria': 'ENTRADA',
            'titulo': 'Indicadores econômicos',
            'guarda': 'Os percentuais mensais dos indicadores econômicos.',
            'origem': 'Fica em outro banco, o DBPRDINDICADORECONOMICO. O aplicativo só lê.',
            'quando': 'Consultada ao calcular os Índices do Dia 1.',
            'uso': 'Fornece o indicador de tipo 2 do novo mês, que corrige o preço dos títulos.',
            'obs': 'Se o indicador do mês ainda não foi publicado, o cálculo para e nada é gravado.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'FIN_TB007_RESUMO_CVS', 'categoria': 'CADASTRO', 'titulo': 'Resumo dos títulos',
            'guarda': 'A quantidade e os valores de cada ativo, por contrato e data.',
            'origem': 'Planilha Resumo CVS, pelo botão Importar Planilha.',
            'quando': 'A cada importação. A data e o contrato vêm do nome do arquivo.',
            'uso': 'Alimenta a tela principal, a lista de origem e destino e as quantidades do estoque.',
            'obs': 'Se a data, o contrato e o ativo já existirem, os valores são atualizados. Só a primeira tabela da planilha é '
                   'lida.',
        },
        {
            'nome': 'FIN_TB008_ORIGEM_DESTINO_CVS', 'categoria': 'CADASTRO', 'titulo': 'Origem e destino',
            'guarda': 'De onde veio ou para onde foi cada tipo de título, por data e evento.',
            'origem': 'Tela Preencher Origem / Destino.',
            'quando': 'Ao salvar um item ou vários de uma vez. Limpar apaga a linha, e o item volta para pendente.',
            'uso': 'Mostra o que está pendente e o que já foi preenchido em cada data.',
        },
        {
            'nome': 'FIN_TB016_RECEBIMENTO', 'categoria': 'CADASTRO', 'titulo': 'Recebimentos',
            'guarda': 'O valor recebido e o imposto de renda, por tipo, data e histórico.',
            'origem': 'Tela Recebimento, com os valores do extrato da conta.',
            'quando': 'Ao cadastrar, editar ou excluir um recebimento.',
            'uso': 'Alimenta a lista da tela Recebimento.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PAR_TB020_CALENDARIO', 'categoria': 'PARAMETRO', 'titulo': 'Calendário de dias úteis',
            'guarda': 'Uma linha por data, indicando se é dia útil.',
            'origem': 'Tabela auxiliar. O aplicativo só lê.',
            'quando': 'Consultada ao atualizar o estoque e ao processar o extrato.',
            'uso': 'Define os dias do estoque e a data dos estornos, que é o primeiro dia útil do mês.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'FIN_VW003_SEQUENCIAL_DT_TITULOS_CVS', 'categoria': 'VIEW', 'titulo': 'Sequência das parcelas',
            'guarda': 'O número da parcela dos títulos em cada data.',
            'quando': 'Lida ao calcular os Índices do Dia 1.',
            'uso': 'Entra na conta da amortização.',
        },
        {
            'nome': 'FIN_VW004_ATUALIZACAO_PRORATA_CVS', 'categoria': 'VIEW', 'titulo': 'Preço do título por dia',
            'guarda': 'O preço unitário de cada tipo, atualizado até a data.',
            'quando': 'Lida para cada dia útil ao atualizar o estoque.',
            'uso': 'Multiplicado pela quantidade, dá o valor do estoque no dia.',
            'obs': 'Se não houver preço na data, o estoque é gravado sem valor. Esse dia não é recalculado depois.',
        },
        {
            'nome': 'FIN_VW006_RECEBIMENTO_IR_CVS', 'categoria': 'VIEW', 'titulo': 'Recebimentos e IR previstos',
            'guarda': 'Os recebimentos e o imposto de renda, pela data prevista.',
            'quando': 'Lida ao processar o mês do extrato.',
            'uso': 'Vira linhas do extrato no mês processado.',
        },
        {
            'nome': 'FIN_VW007_ENTRADA_TITULOS_PRORATA_CVS', 'categoria': 'VIEW', 'titulo': 'Entrada de títulos no mês',
            'guarda': 'O preço, os juros e a quantidade dos títulos que entraram durante o mês.',
            'quando': 'Lida ao processar o mês do extrato.',
            'uso': 'O portal soma preço e juros, multiplica pela quantidade e grava uma linha no extrato.',
        },
        {
            'nome': 'FIN_VW008_PROVISAO_ATM_JUROS_CVS', 'categoria': 'VIEW', 'titulo': 'Provisão de ATM e juros',
            'guarda': 'As provisões de atualização monetária e de juros do mês.',
            'quando': 'Lida ao processar o mês do extrato.',
            'uso': 'Cada linha da view vira duas no extrato, uma para cada valor.',
        },
        {
            'nome': 'FIN_VW010_PROVISAO_PRORATA_CVS', 'categoria': 'VIEW', 'titulo': 'Provisão proporcional',
            'guarda': 'As provisões dos títulos que não completaram o mês.',
            'quando': 'Lida ao processar o mês do extrato.',
            'uso': 'Cada linha da view vira duas no extrato, uma para cada valor.',
        },
        {
            'nome': 'FIN_VW011_AJUSTE_SALDO_PROV_JUROS_CVS', 'categoria': 'VIEW', 'titulo': 'Ajuste do saldo',
            'guarda': 'O valor que falta ajustar na provisão de juros de cada mês.',
            'quando': 'Lida ao abrir o extrato e ao clicar em Ajustar Saldo.',
            'uso': 'Quando é diferente de zero, libera o botão Ajustar Saldo.',
        },
        {
            'nome': 'FIN_VW012_RECEBIMENTO_TITULOS_CVS', 'categoria': 'VIEW', 'titulo': 'Previsto x recebido',
            'guarda': 'O valor bruto, o IR, o líquido previsto e o recebido em conta, por data e item.',
            'quando': 'Lida ao abrir ou exportar a tabela de recebimento.',
            'uso': 'O portal calcula a diferença entre o líquido previsto e o recebido.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'FIN_TB010_POSICAO_MENSAL_ESTOQUE_CVS', 'categoria': 'RESULTADO', 'titulo': 'Posição do estoque',
            'guarda': 'A quantidade, o preço e o valor total de cada tipo por dia útil.',
            'origem': 'Calculada pela tela Estoque.',
            'quando': 'Ao clicar em atualizar. Grava todos os dias úteis entre a última posição e hoje.',
            'uso': 'Mostrada na tela Estoque e no Excel.',
            'obs': 'Precisa ter ao menos uma posição inicial. A quantidade é a soma do resumo a partir de 16/07/2024 e é a mesma '
                   'em todos os dias gravados na mesma atualização.',
        },
        {
            'nome': 'FIN_TB015_INDICES_DIA_1', 'categoria': 'RESULTADO', 'titulo': 'Índices do dia 1',
            'guarda': 'O preço atualizado, os juros, a amortização e o ganho de cada tipo no dia 1 do mês.',
            'origem': 'Calculada pelo botão Índices do Dia 1.',
            'quando': 'Um mês por vez, sempre o seguinte ao último gravado.',
            'uso': 'É a base do cálculo do mês seguinte.',
            'obs': 'Precisa ter ao menos um mês inicial. Para recalcular um mês, as linhas dele têm de ser apagadas direto no '
                   'banco.',
        },
        {
            'nome': 'FIN_TB013_EXTRATO_CVS', 'categoria': 'RESULTADO', 'titulo': 'Extrato dos títulos',
            'guarda': 'Cada movimentação com data, histórico, período, valor e saldo.',
            'origem': 'Gerada pela tela Extrato.',
            'quando': 'Ao processar o próximo mês e ao ajustar o saldo.',
            'uso': 'Mostrada na tela Extrato e no Excel. As provisões de um mês viram estornos no mês seguinte.',
            'obs': 'Se o mês de destino já tiver linhas, o processamento é bloqueado. Elas têm de ser apagadas direto no banco.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada importação, cadastro, edição, exclusão e cálculo.',
            'uso': 'Consulta em Logs de Auditoria.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'importar', 'nome': 'Importar o resumo', 'icone': 'fa-file-upload',
            'quando': 'Quando chega uma planilha de títulos. O nome do arquivo precisa seguir o padrão da tela.',
            'etapas': [
                {'titulo': 'Ler e gravar a planilha',
                 'texto': 'Grava os ativos novos e atualiza os que já existem. A leitura para na linha TOTAL.',
                 'funcao': '_processar_excel',
                 'le': ['FIN_TB007_RESUMO_CVS'],
                 'grava': [('FIN_TB007_RESUMO_CVS', 'grava'), ('FIN_TB007_RESUMO_CVS', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Listar o que falta preencher',
                 'texto': 'Cruza o resumo com a tabela de origem e destino. O tipo do título é a quarta letra do ativo.',
                 'funcao': 'origem_destino_index',
                 'le': ['FIN_TB007_RESUMO_CVS', 'FIN_TB008_ORIGEM_DESTINO_CVS']},
                {'titulo': 'Preencher origem e destino',
                 'texto': 'Salva um item ou vários de uma vez. Limpar apaga a linha.',
                 'funcao': 'origem_destino_salvar',
                 'le': ['FIN_TB008_ORIGEM_DESTINO_CVS'],
                 'grava': [('FIN_TB008_ORIGEM_DESTINO_CVS', 'grava'), ('FIN_TB008_ORIGEM_DESTINO_CVS', 'atualiza'),
                           ('FIN_TB008_ORIGEM_DESTINO_CVS', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'indices', 'nome': 'Calcular os índices', 'icone': 'fa-calendar-day',
            'quando': 'Uma vez por mês, depois que o indicador econômico for publicado.',
            'etapas': [
                {'titulo': 'Buscar o mês anterior e o indicador',
                 'texto': 'Pega os preços do último mês gravado, a sequência da parcela e o percentual do novo mês.',
                 'funcao': 'extrato_indices_dia_1',
                 'le': ['FIN_TB015_INDICES_DIA_1', 'FIN_VW003_SEQUENCIAL_DT_TITULOS_CVS', 'tblIndicadorEconomico']},
                {'titulo': 'Gravar o novo mês',
                 'texto': 'Corrige o preço pelo indicador e calcula juros, amortização e ganho. Grava uma linha por tipo.',
                 'funcao': 'extrato_indices_dia_1',
                 'grava': [('FIN_TB015_INDICES_DIA_1', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'estoque', 'nome': 'Atualizar o estoque', 'icone': 'fa-boxes',
            'quando': 'Sempre que quiser trazer o estoque até hoje.',
            'etapas': [
                {'titulo': 'Descobrir os dias que faltam',
                 'texto': 'Lista os dias úteis entre a última posição gravada e hoje e soma a quantidade de cada tipo.',
                 'funcao': 'estoque_atualizar',
                 'le': ['FIN_TB010_POSICAO_MENSAL_ESTOQUE_CVS', 'PAR_TB020_CALENDARIO', 'FIN_TB007_RESUMO_CVS']},
                {'titulo': 'Gravar uma posição por dia',
                 'texto': 'Busca o preço do dia, multiplica pela quantidade e grava. Se algo falhar, nenhum dia é gravado.',
                 'funcao': 'estoque_atualizar',
                 'le': ['FIN_VW004_ATUALIZACAO_PRORATA_CVS'],
                 'grava': [('FIN_TB010_POSICAO_MENSAL_ESTOQUE_CVS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'recebimento', 'nome': 'Informar recebimentos', 'icone': 'fa-hand-holding-usd',
            'quando': 'Quando os juros e a amortização caem na conta.',
            'etapas': [
                {'titulo': 'Cadastrar o valor recebido',
                 'texto': 'Informa tipo, data, histórico, valor e IR. Na edição, só os valores mudam.',
                 'funcao': 'recebimento_salvar',
                 'le': ['FIN_TB016_RECEBIMENTO'],
                 'grava': [('FIN_TB016_RECEBIMENTO', 'grava'), ('FIN_TB016_RECEBIMENTO', 'atualiza'),
                           ('FIN_TB016_RECEBIMENTO', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Comparar previsto e recebido',
                 'texto': 'Mostra a tabela da data escolhida, com a diferença e os totais.',
                 'funcao': '_coletar_tabela_recebimento',
                 'le': ['FIN_VW012_RECEBIMENTO_TITULOS_CVS']},
            ],
        },
        {
            'id': 'extrato', 'nome': 'Processar o extrato', 'icone': 'fa-receipt',
            'quando': 'Uma vez por mês. O destino é sempre o mês seguinte ao último gravado. Se algo falhar no processamento, '
                      'nada é gravado.',
            'etapas': [
                {'titulo': 'Estornar as provisões do mês anterior',
                 'texto': 'Cada provisão do último mês entra com o sinal trocado, no primeiro dia útil do novo mês.',
                 'funcao': 'extrato_processar_provisoes',
                 'le': ['FIN_TB013_EXTRATO_CVS', 'PAR_TB020_CALENDARIO'],
                 'grava': [('FIN_TB013_EXTRATO_CVS', 'grava')]},
                {'titulo': 'Lançar incorporações, recebimentos e entradas',
                 'texto': 'Inclui o que aconteceu no mês, na ordem das fontes abaixo.',
                 'funcao': 'extrato_processar_provisoes',
                 'le': ['FIN_TB014_INCORPORACOES_MES_CVS', 'FIN_VW006_RECEBIMENTO_IR_CVS',
                        'FIN_VW007_ENTRADA_TITULOS_PRORATA_CVS'],
                 'grava': [('FIN_TB013_EXTRATO_CVS', 'grava')]},
                {'titulo': 'Lançar as novas provisões',
                 'texto': 'Cada linha das views vira duas no extrato.',
                 'funcao': 'extrato_processar_provisoes',
                 'le': ['FIN_VW008_PROVISAO_ATM_JUROS_CVS', 'FIN_VW010_PROVISAO_PRORATA_CVS'],
                 'grava': [('FIN_TB013_EXTRATO_CVS', 'grava')]},
                {'titulo': 'Recalcular o saldo do mês',
                 'texto': 'Parte do último saldo do mês anterior e soma linha a linha, por data e ordem.',
                 'funcao': 'extrato_processar_provisoes',
                 'le': ['FIN_TB013_EXTRATO_CVS'],
                 'grava': [('FIN_TB013_EXTRATO_CVS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Ajustar o saldo, se precisar',
                 'texto': 'É um botão separado. Soma o ajuste na última Provisão Juros Pro Rata do tipo A e refaz os saldos das '
                          'linhas gravadas depois dela.',
                 'funcao': 'extrato_ajustar_saldo',
                 'le': ['FIN_VW011_AJUSTE_SALDO_PROV_JUROS_CVS', 'FIN_TB013_EXTRATO_CVS'],
                 'grava': [('FIN_TB013_EXTRATO_CVS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
    ],
}
