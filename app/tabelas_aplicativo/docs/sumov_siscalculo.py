# -*- coding: utf-8 -*-
"""
Documentação das tabelas de SISCalculo (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

_BANCO_INDICES = 'DBPRDINDICADORECONOMICO'

DOC = {
    'chave': 'sumov_siscalculo',
    'nome': 'SISCalculo',
    'icone': 'fa-calculator',
    'endpoint_voltar': 'siscalculo.index',
    'resumo': (
        'Do Excel com as cotas em atraso até o valor atualizado de cada parcela, com correção pelo índice, juros, multa e '
        'separação do que está prescrito.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não cria tabelas com #. A MOV_TB030 faz o papel de transição: recebe o Excel e é refeita, para '
        'o mesmo imóvel e a mesma data, a cada processamento.'
    ),

    'arquivos': [
        'app/routes/siscalculo_routes.py',
        'app/models/siscalculo.py',
        'app/utils/siscalculo_calc.py',
        'app/utils/audit.py',
    ],

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'tblIndicadorEconomico', 'categoria': 'ENTRADA', 'titulo': 'Índices econômicos mês a mês',
            'schema': 'dbo', 'banco': _BANCO_INDICES,
            'guarda': 'O percentual de cada índice por período.',
            'origem': 'Banco corporativo de indicadores. O portal só lê.',
            'quando': 'Lida uma vez para cada parcela em atraso.',
            'uso': 'Os percentuais entre o mês do vencimento e o da atualização são acumulados e corrigem a cota.',
            'obs': 'O mês da data de atualização entra no acúmulo. Se não houver índice no período, a correção fica em zero.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PAR023_INDICES_ECONOMICOS', 'categoria': 'PARAMETRO', 'titulo': 'Nomes dos índices',
            'guarda': 'Código e descrição de cada índice econômico.',
            'origem': 'Cadastro mantido fora desta tela.',
            'quando': 'Lida ao abrir a tela, os resultados e os relatórios.',
            'uso': 'Monta a lista de índices e dá nome ao índice usado em cada cálculo.',
            'obs': 'A tela só oferece os índices 2, 5, 7 e 9.',
        },
        {
            'nome': 'MOV_TB038_TIPO_PARCELA', 'categoria': 'PARAMETRO', 'titulo': 'Tipos de parcela',
            'guarda': 'Código e descrição dos tipos de parcela, como a cota de condomínio.',
            'origem': 'Cadastro mantido fora desta tela.',
            'quando': 'Lida nos resultados e no PDF.',
            'uso': 'Dá nome aos totais por tipo.',
            'obs': 'Parcela sem tipo, ou com tipo fora de 1 a 5, entra como 1 (cota de condomínio).',
        },

        # ---------------- Transição ----------------
        {
            'nome': 'MOV_TB030_SISCALCULO_DADOS', 'categoria': 'TRANSICAO', 'titulo': 'Parcelas lidas do Excel',
            'guarda': 'As parcelas a calcular: imóvel, condomínio, vencimento, valor da cota e tipo.',
            'origem': 'Excel enviado na tela: imóvel em B1, condomínio em B2 e parcelas a partir da linha 4.',
            'quando': 'A cada processamento. As linhas do mesmo imóvel e da mesma data são apagadas e gravadas de novo.',
            'uso': 'É a base do cálculo e fornece o nome do condomínio para os resultados e o PDF.',
            'obs': 'Linhas sem data, sem valor ou com ano fora do aceitável (antes de 1990 ou mais de 2 anos à frente) não '
                   'entram.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'MOV_TB031_SISCALCULO_CALCULOS', 'categoria': 'RESULTADO', 'titulo': 'Parcelas calculadas',
            'guarda': 'Cada parcela com meses de atraso, correção, juros, multa e total, além do percentual de honorários.',
            'origem': 'Resultado do cálculo.',
            'quando': 'A cada processamento. O cálculo anterior do mesmo imóvel, data e índice é apagado antes.',
            'uso': 'Alimenta o histórico, os resultados, o Excel, o PDF e a Cláusula de Prejuízo. Também é lida pela '
                   'Deliberação de Pagamento.',
            'obs': 'PRESCRITO = 1 marca as parcelas prescritas, calculadas só para demonstração. VR_TOTAL não inclui os '
                   'honorários, que são somados na hora de mostrar.',
        },
        {
            'nome': 'MOV_TB032_SISCALCULO_PRESCRICOES', 'categoria': 'RESULTADO', 'titulo': 'Parcelas prescritas',
            'guarda': 'As parcelas do Excel que caíram no período de prescrição informado, com o período e o usuário.',
            'origem': 'Separadas durante a leitura do Excel.',
            'quando': 'Quando a prescrição é marcada na tela. As do mesmo imóvel, data e índice são apagadas antes.',
            'uso': 'São calculadas à parte e gravadas na tabela de cálculos como prescritas.',
        },
        {
            'nome': 'PEN_TB013_TABELA_PRINCIPAL', 'categoria': 'RESULTADO', 'titulo': 'Pendências (cláusula de prejuízo)',
            'guarda': 'A pendência aberta contra a CAIXA com o valor do prejuízo apurado.',
            'origem': 'Botão Salvar da tela Cláusula de Prejuízo.',
            'quando': 'A cada cláusula salva. Sempre inclui uma linha nova.',
            'uso': 'É a tabela de pendências lida por Cobrados vs Retidos e Cobrado vs Repassado.',
            'obs': 'A tela Inclusão de Pendências usa outra tabela, a PEN_TB015. Carteira 4, ocorrência 1, status 3 e devedor CAIXA são fixos no código. O número do registro é o maior '
                   'existente mais 1.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'MOV_TB001_IMOVEL', 'categoria': 'APOIO', 'titulo': 'Endereço do imóvel',
            'guarda': 'Cadastro de imóveis; aqui só o endereço é usado.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Ao gerar o PDF.',
            'uso': 'Mostra o endereço no cabeçalho do PDF.',
            'obs': 'Se a tabela não existir ou o imóvel não for encontrado, o PDF sai sem o endereço e sem aviso na tela.',
        },
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada processamento concluído e a cada cláusula de prejuízo salva.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'processar', 'nome': 'Calcular', 'icone': 'fa-calculator',
            'quando': 'Ao enviar o Excel e clicar em processar.',
            'etapas': [
                {
                    'titulo': 'Limpar e importar o Excel', 'funcao': 'processar',
                    'texto': 'Apaga o processamento anterior do imóvel naquela data e grava as parcelas. As que caem no período '
                             'de prescrição vão para a tabela de prescrições, e não para a de dados.',
                    'grava': [('MOV_TB030_SISCALCULO_DADOS', 'apaga'), ('MOV_TB031_SISCALCULO_CALCULOS', 'apaga'),
                              ('MOV_TB032_SISCALCULO_PRESCRICOES', 'apaga'), ('MOV_TB030_SISCALCULO_DADOS', 'grava'),
                              ('MOV_TB032_SISCALCULO_PRESCRICOES', 'grava')],
                },
                {
                    'titulo': 'Buscar os índices', 'funcao': '_obter_indices_periodo',
                    'texto': 'Para cada parcela, lê os percentuais do índice entre o vencimento e a data de atualização.',
                    'le': ['tblIndicadorEconomico'],
                },
                {
                    'titulo': 'Calcular e gravar', 'funcao': 'calcular',
                    'texto': 'Corrige a cota pelo índice acumulado e soma juros de 1% ao mês e multa (10% para vencimento até '
                             '10/01/2003, 2% depois). Grava primeiro as parcelas válidas e depois as prescritas.',
                    'le': ['MOV_TB030_SISCALCULO_DADOS', 'MOV_TB032_SISCALCULO_PRESCRICOES'],
                    'grava': [('MOV_TB031_SISCALCULO_CALCULOS', 'apaga'), ('MOV_TB031_SISCALCULO_CALCULOS', 'grava')],
                },
            ],
        },
        {
            'id': 'resultados', 'nome': 'Ver e exportar', 'icone': 'fa-file-pdf',
            'quando': 'Depois do cálculo ou pelo histórico.',
            'etapas': [
                {
                    'titulo': 'Histórico e filtro', 'funcao': 'index',
                    'texto': 'Lista os cálculos já feitos, agrupados por imóvel, data e índice.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'Tela de resultados', 'funcao': 'resultados',
                    'texto': 'Mostra as parcelas válidas e, se houver prescrição, também as prescritas e a visão completa.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'MOV_TB030_SISCALCULO_DADOS', 'MOV_TB038_TIPO_PARCELA',
                           'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'Excel', 'funcao': 'exportar_resultados',
                    'texto': 'Gera a planilha com as parcelas calculadas.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'PDF', 'funcao': 'exportar_pdf',
                    'texto': 'Gera o demonstrativo com totais por tipo, parcelas prescritas e endereço do imóvel.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'MOV_TB030_SISCALCULO_DADOS', 'MOV_TB038_TIPO_PARCELA',
                           'PAR023_INDICES_ECONOMICOS', 'MOV_TB001_IMOVEL'],
                },
            ],
        },
        {
            'id': 'prejuizo', 'nome': 'Cláusula de Prejuízo', 'icone': 'fa-balance-scale',
            'quando': 'Quando o mesmo contrato tem cálculos em duas datas.',
            'etapas': [
                {
                    'titulo': 'Escolher contrato e datas', 'funcao': 'buscar_datas_contrato',
                    'texto': 'Lista os contratos com cálculo e, para o escolhido, as datas e os valores.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'Calcular o prejuízo', 'funcao': 'calcular_clausula_prejuizo',
                    'texto': 'Subtrai o total da data maior do total da data menor. Se não houve queda, o prejuízo é zero.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS'],
                },
                {
                    'titulo': 'Salvar a pendência', 'funcao': 'salvar_clausula_prejuizo',
                    'texto': 'Inclui a pendência em nome da CAIXA com o valor apurado.',
                    'le': ['PEN_TB013_TABELA_PRINCIPAL'],
                    'grava': [('PEN_TB013_TABELA_PRINCIPAL', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
