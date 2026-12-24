# -*- coding: utf-8 -*-
"""
Documentação das tabelas do Vencimento de Laudos (SUMOV).

Colunas, tipos, chaves, linhas e datas são lidos ao vivo do SQL Server
(ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_laudos',
    'nome': 'Vencimento de Laudos',
    'icone': 'fa-file-signature',
    'endpoint_voltar': 'sumov.vencimento_laudos',
    'resumo': (
        'Calcula quando vence o laudo de cada imóvel, menos os vendidos, excluídos, cancelados, doados e devolvidos ao crédito, e avisa quais estão vencidos ou perto de vencer.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: ele lê uma tabela pronta e calcula o vencimento '
        'na hora, com a data do dia. Nada do cálculo é gravado.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/utils/laudos.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/vencimento-laudos']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'MOV_TB020_IMOVEIS_RM_TOTVS', 'categoria': 'ENTRADA', 'titulo': 'Imóveis do RM/TOTVS',
            'guarda': 'O cadastro dos imóveis, com situação, data do laudo e valor de tabela.',
            'origem': 'Carga do RM/TOTVS. O portal só lê.',
            'quando': 'Ao abrir a tela, filtrar ou exportar. No menu da SUMOV, no máximo uma vez a cada 10 minutos.',
            'uso': 'Fornece o imóvel, a situação, a DT_LAUDO e o VR_TABELA_PRECO usados no cálculo.',
            'obs': 'Imóveis com situação começando por VENDIDO, EXCLUÍDO, CANCELADO, DOAÇÃO ou DEVOLVIDO CRÉDITO, ou sem situação, ficam de fora.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada exportação para Excel.',
            'uso': 'Registra quem exportou, quantos laudos e com quais filtros.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'consulta', 'nome': 'Consultar vencimentos', 'icone': 'fa-file-signature',
            'quando': 'Ao abrir a tela ou aplicar filtros.',
            'etapas': [
                {
                    'titulo': 'Buscar os imóveis', 'funcao': 'buscar_laudos',
                    'texto': 'Lê imóvel, situação, data do laudo e valor de tabela dos imóveis, sem os vendidos, excluídos, cancelados, doados e devolvidos ao crédito.',
                    'le': ['MOV_TB020_IMOVEIS_RM_TOTVS'],
                },
                {
                    'titulo': 'Calcular o vencimento',
                    'texto': 'Soma 2 anos à data do laudo quando o valor passa de R$ 180.000,00 e 4 anos até esse valor. '
                             'Compara com a data do dia e define a faixa e a cor do alerta.',
                },
            ],
        },
        {
            'id': 'exportacao', 'nome': 'Exportar para Excel', 'icone': 'fa-file-excel',
            'quando': 'Ao clicar em Exportar para Excel.',
            'etapas': [
                {
                    'titulo': 'Gerar a planilha', 'funcao': 'vencimento_laudos_exportar',
                    'texto': 'Refaz a consulta com os filtros da tela, monta a planilha e registra a exportação.',
                    'grava': [('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
