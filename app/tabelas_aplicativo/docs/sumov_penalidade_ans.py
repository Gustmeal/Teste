# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Penalidades ANS (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_penalidade_ans',
    'nome': 'Penalidades ANS',
    'icone': 'fa-exclamation-triangle',
    'endpoint_voltar': 'sumov.penalidade_ans_index',
    'resumo': (
        'Calcula a penalidade por atraso de cada imóvel nos contratos ANS, a partir da data de entrada no estoque, do prazo '
        'e da tarifa de cada contrato.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: o cálculo é feito na memória do portal e só vai '
        'para o banco quando a deliberação é salva.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/models/penalidade_ans.py',
        'app/models/deliberacao_ans.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/penalidade-ans']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'MOV_TB004_DESPESAS_ANALITICO', 'categoria': 'ENTRADA', 'titulo': 'Despesas do imóvel',
            'guarda': 'As despesas pagas, com o item e a data de pagamento de cada uma.',
            'origem': 'Carga do SISGEA e pagamentos lançados em Despesas e Pagamentos. Esta tela só lê.',
            'quando': 'A cada cálculo.',
            'uso': 'A despesa mais recente de IPTU ou condomínio decide o prazo do Contrato 03/2014.',
        },
        {
            'nome': 'MOV_TB003_DESPESAS', 'categoria': 'ENTRADA', 'titulo': 'Classificação das despesas',
            'guarda': 'O tipo a que cada despesa pertence.',
            'origem': 'Carga externa. Esta tela só lê.',
            'quando': 'A cada cálculo, ligada às despesas do imóvel.',
            'uso': 'Diz se a despesa é IPTU (120 dias) ou condomínio (150 dias).',
            'obs': 'Sem nenhuma despesa dos dois tipos, o prazo usado é de 150 dias.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'MOV_TB036_PENALIDADE_ANS', 'categoria': 'PARAMETRO', 'titulo': 'Contratos ANS',
            'guarda': 'Os contratos de referência, com início e fim de vigência, tarifa e prazo em dias.',
            'origem': 'Tela de cadastro de contrato ANS.',
            'quando': 'A cada contrato cadastrado.',
            'uso': 'A tarifa multiplica os meses de atraso; a vigência limita o período da penalidade.',
            'obs': 'O prazo dos contratos s/nº, 03/2014 e 13/2019 está escrito no código. PRAZO_DIAS só vale para os demais.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'MOV_VW012_IMOVEIS_ENTRADA_VENDA_LAUDO_DESPESA', 'categoria': 'VIEW',
            'titulo': 'Entrada, venda e laudo do imóvel',
            'guarda': 'Data de entrada no estoque, data e valor da venda, data e valor do laudo de cada imóvel.',
            'quando': 'A cada cálculo.',
            'uso': 'A entrada no estoque é o ponto de partida do prazo. Venda e laudo são só informativos.',
            'obs': 'Sem data de entrada no estoque, o cálculo não é feito.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'MOV_TB037_DELIBERACAO_ANS', 'categoria': 'RESULTADO', 'titulo': 'Deliberações de penalidade',
            'guarda': 'Uma linha por imóvel, com meses e valor da penalidade em cada um dos três contratos e o total.',
            'origem': 'Botão de salvar da tela de cálculo.',
            'quando': 'Ao salvar. Se o imóvel já tem deliberação, ela é atualizada.',
            'uso': 'Alimenta a lista, os totais e os filtros da tela inicial.',
            'obs': 'Há colunas só para os contratos s/nº, 03/2014 e 13/2019. A exclusão apaga a linha.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada contrato cadastrado e a cada deliberação salva ou excluída.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'calcular', 'nome': 'Calcular e salvar', 'icone': 'fa-calculator',
            'quando': 'Quando é preciso apurar a penalidade de um imóvel.',
            'etapas': [
                {
                    'titulo': 'Buscar o imóvel e calcular', 'funcao': 'penalidade_ans_consultar',
                    'texto': 'Lê a entrada no estoque e, para cada contrato, conta os meses entre o fim do prazo e o fim da '
                             'vigência. O valor é a quantidade de meses vezes a tarifa. Nada é gravado aqui.',
                    'le': ['MOV_VW012_IMOVEIS_ENTRADA_VENDA_LAUDO_DESPESA', 'MOV_TB036_PENALIDADE_ANS'],
                },
                {
                    'titulo': 'Definir o prazo do 03/2014', 'funcao': 'verificar_tipo_despesa_contrato',
                    'texto': 'Pega a despesa mais recente do imóvel: 120 dias se for IPTU e 150 nos outros casos.',
                    'le': ['MOV_TB004_DESPESAS_ANALITICO', 'MOV_TB003_DESPESAS'],
                },
                {
                    'titulo': 'Salvar a deliberação', 'funcao': 'penalidade_ans_salvar_deliberacao',
                    'texto': 'Grava os meses e valores dos três contratos e o total do imóvel.',
                    'grava': [('MOV_TB037_DELIBERACAO_ANS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'manter', 'nome': 'Consultar e manter', 'icone': 'fa-list',
            'quando': 'Para acompanhar as deliberações ou cadastrar contratos.',
            'etapas': [
                {
                    'titulo': 'Tela inicial', 'funcao': 'penalidade_ans_index',
                    'texto': 'Lista as deliberações com filtros e conta os contratos cadastrados.',
                    'le': ['MOV_TB037_DELIBERACAO_ANS', 'MOV_TB036_PENALIDADE_ANS'],
                },
                {
                    'titulo': 'Cadastrar contrato ANS', 'funcao': 'penalidade_ans_nova',
                    'texto': 'Inclui um contrato com vigência, tarifa e prazo, se ainda não existir.',
                    'le': ['MOV_TB036_PENALIDADE_ANS'],
                    'grava': [('MOV_TB036_PENALIDADE_ANS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Excluir deliberação', 'funcao': 'penalidade_ans_excluir_deliberacao',
                    'texto': 'Apaga a deliberação do imóvel.',
                    'grava': [('MOV_TB037_DELIBERACAO_ANS', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
