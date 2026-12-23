# -*- coding: utf-8 -*-
"""
Documentação das tabelas da Análise Financeira PF: parâmetros com vigência,
contratos, fluxo de caixa, simulação de equilíbrio, Nota Técnica e resumo.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'analise_financeira_pf',
    'nome': 'Análise Financeira PF',
    'icone': 'fa-home',
    'endpoint_voltar': 'analise_financeira_pf.index',
    'tema': 'azul',
    'degrade': ('#4468d6', '#224abe'),   # mesmo azul dos cabeçalhos da tela
    'resumo': (
        'Dos contratos importados até a Nota Técnica. O portal monta o fluxo mês a mês de cada contrato, calcula o VPL da '
        'execução extrajudicial e simula o ponto de equilíbrio quando ele é negativo.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: o fluxo é calculado na memória do portal e gravado '
        'direto nas tabelas finais.'
    ),

    'arquivos': [
        'app/routes/analise_financeira_pf_routes.py',
        'app/utils/analise_financeira_pf_calculo.py',
        'app/utils/analise_financeira_pf_nota.py',
        'app/utils/analise_financeira_pf_pdf.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Cadastro ----------------
        {
            'nome': 'FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS', 'categoria': 'CADASTRO', 'titulo': 'Contratos da análise',
            'guarda': 'O contrato, o mutuário, os débitos propter rem, o laudo de avaliação, os memorandos e o gerente.',
            'origem': 'Planilha-modelo preenchida, pelo botão Importar.',
            'quando': 'A cada importação. Contrato que já existe é atualizado. O memorando da Gefin e o gerente são pedidos ao '
                      'gerar a nota ou o resumo.',
            'uso': 'Fornece o valor do imóvel e os débitos para o cálculo e os dados que completam a Nota Técnica.',
            'obs': 'Se uma linha da planilha tiver erro, nada é gravado. Excluir um contrato não apaga o cálculo já feito.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'FIN_TB034_ANALISE_FINANCEIRA_PF_PARAMETROS', 'categoria': 'PARAMETRO', 'titulo': 'Parâmetros com vigência',
            'guarda': 'Os custos, percentuais e prazos do cálculo e os dados de referência da nota, com início e fim de '
                      'vigência.',
            'origem': 'Tela principal, em Parâmetros da análise.',
            'quando': 'Ao salvar uma nova vigência. A atual é encerrada na data informada e uma nova linha começa no dia '
                      'seguinte.',
            'uso': 'O cálculo usa a linha em vigor no dia em que é executado.',
            'obs': 'Os valores antigos nunca são alterados. O prazo em meses é calculado pelo portal: anos vezes 12.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'FIN_VW036_ANALISE_FINANCEIRA_PF_CUSTO_MEDIO', 'categoria': 'VIEW', 'titulo': 'Custo médio por mês',
            'guarda': 'A taxa anual de desconto de cada mês.',
            'quando': 'Lida ao abrir a tela de cálculo, ao calcular e ao mostrar ou exportar o fluxo.',
            'uso': 'Traz os valores futuros para o valor presente. Mês sem taxa repete a do mês anterior.',
            'obs': 'A taxa usada não é gravada junto com o fluxo. Se a view mudar depois, a tela mostra a taxa nova ao lado do '
                   'valor presente calculado com a antiga.',
        },
        {
            'nome': 'FIN_VW037_ANALISE_FINANCEIRA_PF_NOTA', 'categoria': 'VIEW', 'titulo': 'Textos da Nota Técnica',
            'guarda': 'Os trechos do texto da nota e o valor de cada um, por contrato.',
            'quando': 'Lida ao gerar a Nota Técnica.',
            'uso': 'O portal troca cada "..." pelo valor e monta o Word ou o PDF.',
            'obs': 'No Word, o trecho que ficar sem valor sai destacado em amarelo.',
        },
        {
            'nome': 'FIN_VW038_ANALISE_FINANCEIRA_PF_RESUMOS', 'categoria': 'VIEW', 'titulo': 'Textos do resumo',
            'guarda': 'Os itens do resumo e o valor de cada um, por contrato.',
            'quando': 'Lida ao abrir o painel de resumo e ao exportar.',
            'uso': 'Monta o resumo na tela, no Excel e no PDF.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'FIN_TB036_ANALISE_FINANCEIRA_PF_FLUXOS', 'categoria': 'RESULTADO', 'titulo': 'Fluxo mês a mês',
            'guarda': 'As despesas, a venda, o total e o valor presente de cada mês do contrato.',
            'origem': 'Calculada pela tela Calcular fluxo.',
            'quando': 'A cada cálculo. O fluxo anterior do contrato é apagado, seja qual for a data.',
            'uso': 'A soma do valor presente é o VPL do contrato. Alimenta a tela de resultados, o Excel e o PDF.',
        },
        {
            'nome': 'FIN_TB037_ANALISE_FINANCEIRA_PF_SIMULACAO', 'categoria': 'RESULTADO', 'titulo': 'Situação e equilíbrio',
            'guarda': 'O VPL, a situação e o valor de débitos propter rem que zeraria o VPL.',
            'origem': 'Calculada junto com o fluxo.',
            'quando': 'A cada cálculo, uma linha por contrato. A anterior é apagada.',
            'uso': 'Classifica o contrato em positivo, negativo reversível ou negativo irreversível e monta o fluxo Meta.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada mudança de parâmetros ou contratos, cálculo, exportação e nota gerada.',
            'uso': 'Consulta em Logs de Auditoria.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'preparar', 'nome': 'Preparar os dados', 'icone': 'fa-sliders-h',
            'quando': 'Antes do cálculo, quando um parâmetro mudar ou houver contratos novos.',
            'etapas': [
                {'titulo': 'Salvar os parâmetros',
                 'texto': 'Encerra a vigência atual e cria outra com os valores editados. Os demais são repetidos.',
                 'funcao': 'salvar_parametros',
                 'le': ['FIN_TB034_ANALISE_FINANCEIRA_PF_PARAMETROS'],
                 'grava': [('FIN_TB034_ANALISE_FINANCEIRA_PF_PARAMETROS', 'atualiza'),
                           ('FIN_TB034_ANALISE_FINANCEIRA_PF_PARAMETROS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Importar os contratos',
                 'texto': 'Confere todas as linhas da planilha antes de gravar. Se o contrato se repetir, vale a última linha.',
                 'funcao': '_gravar_contratos',
                 'grava': [('FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS', 'atualiza'),
                           ('FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Excluir um contrato, se precisar',
                 'texto': 'Tira o contrato da lista. O fluxo e a simulação dele continuam nos resultados.',
                 'funcao': 'excluir_contrato',
                 'le': ['FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS'],
                 'grava': [('FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'calcular', 'nome': 'Calcular o fluxo', 'icone': 'fa-calculator',
            'quando': 'Ao escolher os contratos e o mês de referência. Se um contrato falhar, nenhum é gravado.',
            'etapas': [
                {'titulo': 'Buscar parâmetros, contratos e taxas',
                 'texto': 'Usa os parâmetros em vigor hoje e a taxa de cada mês. O mês de referência precisa ter taxa.',
                 'funcao': 'executar_calculo',
                 'le': ['FIN_TB034_ANALISE_FINANCEIRA_PF_PARAMETROS', 'FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS',
                        'FIN_VW036_ANALISE_FINANCEIRA_PF_CUSTO_MEDIO']},
                {'titulo': 'Montar o fluxo e o VPL',
                 'texto': 'Do mês de referência até a venda, soma custos, consolidação, débitos e venda e traz tudo para o valor '
                          'presente. A conta é feita na memória.',
                 'funcao': 'calcular_fluxo'},
                {'titulo': 'Simular o equilíbrio',
                 'texto': 'Com VPL negativo, encontra o valor de débitos propter rem que o zera. Se nem com débito zero ele fica '
                          'positivo, é irreversível.',
                 'funcao': 'simular_equilibrio'},
                {'titulo': 'Substituir o cálculo do contrato',
                 'texto': 'Apaga o fluxo e a simulação anteriores e grava os novos. Cada contrato tem um único cálculo.',
                 'funcao': 'gravar_fluxo',
                 'grava': [('FIN_TB036_ANALISE_FINANCEIRA_PF_FLUXOS', 'apaga'),
                           ('FIN_TB037_ANALISE_FINANCEIRA_PF_SIMULACAO', 'apaga'),
                           ('FIN_TB036_ANALISE_FINANCEIRA_PF_FLUXOS', 'grava'),
                           ('FIN_TB037_ANALISE_FINANCEIRA_PF_SIMULACAO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'resultados', 'nome': 'Consultar resultados', 'icone': 'fa-chart-line',
            'quando': 'Depois do cálculo, na tela ou em Excel e PDF.',
            'etapas': [
                {'titulo': 'Listar os contratos calculados',
                 'texto': 'Mostra o VPL e a situação de cada um. O nome e o laudo vêm do cadastro atual, não do dia do cálculo.',
                 'funcao': 'listar_resumo_calculo',
                 'le': ['FIN_TB036_ANALISE_FINANCEIRA_PF_FLUXOS', 'FIN_TB037_ANALISE_FINANCEIRA_PF_SIMULACAO',
                        'FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS']},
                {'titulo': 'Abrir o fluxo de um contrato',
                 'texto': 'Mostra os meses gravados. Na visão Meta, troca os débitos pelo valor simulado, sem gravar nada.',
                 'funcao': 'obter_fluxo_gravado',
                 'le': ['FIN_TB036_ANALISE_FINANCEIRA_PF_FLUXOS', 'FIN_VW036_ANALISE_FINANCEIRA_PF_CUSTO_MEDIO']},
            ],
        },
        {
            'id': 'nota', 'nome': 'Gerar a nota e o resumo', 'icone': 'fa-file-word',
            'quando': 'Quando a análise do contrato estiver pronta.',
            'etapas': [
                {'titulo': 'Informar memorando e gerente',
                 'texto': 'É pedido na primeira vez. Os dois ficam gravados no contrato, e a importação não os apaga.',
                 'funcao': 'salvar_dados_nota',
                 'le': ['FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS'],
                 'grava': [('FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Gerar a Nota Técnica',
                 'texto': 'Monta o Word ou o PDF com os textos da view e a assinatura de quem está logado.',
                 'funcao': 'carregar_textos',
                 'le': ['FIN_VW037_ANALISE_FINANCEIRA_PF_NOTA', 'FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS'],
                 'grava': [('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Ver ou exportar o resumo',
                 'texto': 'Um contrato ou todos os do filtro. Abrir na tela não gera registro, só exportar.',
                 'funcao': 'carregar_resumo',
                 'le': ['FIN_VW038_ANALISE_FINANCEIRA_PF_RESUMOS', 'FIN_TB035_ANALISE_FINANCEIRA_PF_CONTRATOS'],
                 'grava': [('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
    ],
}
