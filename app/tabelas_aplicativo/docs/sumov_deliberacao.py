# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Deliberação de Pagamento (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

_BANCO_SISJUD = 'BDEMGEAODS'

_TABELAS_DO_CONTRATO = [
    'MOV_TB012_IMOVEIS_NAO_USO_ESTOQUE', 'MOV_TB001_IMOVEIS_NAO_USO_STATUS', 'MOV_TB020_IMOVEIS_RM_TOTVS',
    'MOV_TB023_VENDA_IMOVEIS_RM_TOTVS', 'MOV_TB017_DESPESAS_MANUTENCAO', 'MOV_TB004_DESPESAS_ANALITICO',
    'MOV_TB014_DESPESAS_EXECUCAO_SISINC',
]

DOC = {
    'chave': 'sumov_deliberacao',
    'nome': 'Deliberação de Pagamento',
    'icone': 'fa-gavel',
    'endpoint_voltar': 'sumov.deliberacao_pagamento',
    'resumo': (
        'Reúne em um só documento os dados do imóvel, as despesas já pagas, os processos judiciais e os cálculos do '
        'SISCalculo, para os gestores decidirem o pagamento.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição: a consolidação dos cálculos é feita na memória do '
        'portal e só o resultado é gravado.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/models/deliberacao_pagamento.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/deliberacao-pagamento']},

    'tabelas': [
        # ---------------- Entrada: SISCalculo ----------------
        {
            'nome': 'MOV_TB031_SISCALCULO_CALCULOS', 'categoria': 'ENTRADA', 'titulo': 'Cálculos do SISCalculo',
            'guarda': 'As parcelas atualizadas de cada contrato, por data e índice.',
            'origem': 'Gravada pelo SISCalculo.',
            'quando': 'Ao buscar o contrato e ao consolidar os cálculos escolhidos.',
            'uso': 'Oferece os cálculos disponíveis e fornece os valores somados na deliberação.',
            'obs': 'Mais de um cálculo pode ser somado, desde que todos usem o mesmo índice.',
        },
        {
            'nome': 'MOV_TB030_SISCALCULO_DADOS', 'categoria': 'ENTRADA', 'titulo': 'Parcelas importadas no SISCalculo',
            'guarda': 'As parcelas do Excel, com vencimento e valor da cota.',
            'origem': 'Gravada pelo SISCalculo.',
            'quando': 'Ao consolidar os cálculos.',
            'uso': 'Fornece a soma e a quantidade das cotas e o período de cobrança (menor e maior vencimento).',
        },
        {
            'nome': 'MOV_TB032_SISCALCULO_PRESCRICOES', 'categoria': 'ENTRADA', 'titulo': 'Parcelas prescritas',
            'guarda': 'As parcelas retiradas do cálculo por prescrição.',
            'origem': 'Gravada pelo SISCalculo.',
            'quando': 'Ao consolidar os cálculos.',
            'uso': 'Informa o período e o valor prescrito.',
        },

        # ---------------- Entrada: imóvel ----------------
        {
            'nome': 'MOV_TB012_IMOVEIS_NAO_USO_ESTOQUE', 'categoria': 'ENTRADA', 'titulo': 'Imóveis em estoque',
            'guarda': 'Os imóveis não de uso que estão no estoque.',
            'origem': 'Carga externa. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'Fornece a data de entrada do imóvel no estoque.',
        },
        {
            'nome': 'MOV_TB001_IMOVEIS_NAO_USO_STATUS', 'categoria': 'ENTRADA', 'titulo': 'Avaliação e laudo',
            'guarda': 'O valor de avaliação e a data do laudo de cada imóvel, por data de referência.',
            'origem': 'Carga externa. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'Informa a avaliação e o laudo da referência mais recente.',
        },
        {
            'nome': 'MOV_TB020_IMOVEIS_RM_TOTVS', 'categoria': 'ENTRADA', 'titulo': 'Imóveis do RM/TOTVS',
            'guarda': 'O cadastro do imóvel no RM, com a situação.',
            'origem': 'Carga do RM/TOTVS. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'Informa o status do imóvel na deliberação.',
        },
        {
            'nome': 'MOV_TB023_VENDA_IMOVEIS_RM_TOTVS', 'categoria': 'ENTRADA', 'titulo': 'Vendas do RM/TOTVS',
            'guarda': 'Data, valor e situação da venda do imóvel.',
            'origem': 'Carga do RM/TOTVS. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'Informa a venda do imóvel, quando houve.',
        },

        # ---------------- Entrada: despesas e processos ----------------
        {
            'nome': 'MOV_TB017_DESPESAS_MANUTENCAO', 'categoria': 'ENTRADA', 'titulo': 'Débitos do SISDEX',
            'guarda': 'As despesas de manutenção do imóvel.',
            'origem': 'Carga do SISDEX. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'É somada como o total de débitos do SISDEX.',
        },
        {
            'nome': 'MOV_TB004_DESPESAS_ANALITICO', 'categoria': 'ENTRADA', 'titulo': 'Débitos do SISGEA',
            'guarda': 'As despesas pagas do contrato.',
            'origem': 'Carga do SISGEA e pagamentos lançados em Despesas e Pagamentos. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'É somada como o total de débitos do SISGEA.',
            'obs': 'A soma não separa a origem: os pagamentos lançados pela SUMOV entram junto.',
        },
        {
            'nome': 'MOV_TB014_DESPESAS_EXECUCAO_SISINC', 'categoria': 'ENTRADA', 'titulo': 'Débitos do SISINC',
            'guarda': 'As despesas de execução do contrato.',
            'origem': 'Carga do SISINC. Esta tela só lê.',
            'quando': 'Ao buscar o contrato e ao salvar.',
            'uso': 'É somada como o total de débitos do SISINC.',
        },
        {
            'nome': 'tblProcessoCredito', 'categoria': 'ENTRADA', 'titulo': 'Processos do contrato',
            'schema': 'SISJUD', 'banco': _BANCO_SISJUD,
            'guarda': 'A ligação entre o contrato e os números de processo.',
            'origem': 'SISJUD, em outro banco. O portal só lê.',
            'quando': 'Ao buscar o contrato.',
            'uso': 'Encontra os processos judiciais do contrato.',
        },
        {
            'nome': 'tblProcessoEmgea', 'categoria': 'ENTRADA', 'titulo': 'Detalhe do processo',
            'schema': 'SISJUD', 'banco': _BANCO_SISJUD,
            'guarda': 'Comarca, local e fase de cada processo.',
            'origem': 'SISJUD, em outro banco. O portal só lê.',
            'quando': 'Ao buscar o contrato, uma vez por processo encontrado.',
            'uso': 'Mostra a vara e a fase do processo.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PAR023_INDICES_ECONOMICOS', 'categoria': 'PARAMETRO', 'titulo': 'Nomes dos índices',
            'guarda': 'Código e descrição de cada índice econômico.',
            'origem': 'Cadastro mantido fora desta tela.',
            'quando': 'Ao listar os cálculos e montar o documento.',
            'uso': 'Dá nome ao índice de cada cálculo.',
        },
        {
            'nome': 'MOV_TB038_TIPO_PARCELA', 'categoria': 'PARAMETRO', 'titulo': 'Tipos de parcela',
            'guarda': 'Código e descrição dos tipos de parcela.',
            'origem': 'Cadastro mantido fora desta tela.',
            'quando': 'Ao consolidar os cálculos.',
            'uso': 'Dá nome aos totais por tipo.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'MOV_TB033_DELIBERACAO_PAGAMENTO', 'categoria': 'RESULTADO', 'titulo': 'Deliberações',
            'guarda': 'Uma linha por contrato com os dados reunidos, as considerações dos gestores e o status.',
            'origem': 'Formulário da deliberação.',
            'quando': 'Ao criar ou editar.',
            'uso': 'Alimenta a lista, a tela de edição e o PDF.',
            'obs': 'Status RASCUNHO ou DELIBERADO. Criar de novo para o mesmo contrato substitui a deliberação que já existe.',
        },
        {
            'nome': 'MOV_TB062_DELIBERACAO_PAGAMENTO_CALCULOS', 'categoria': 'RESULTADO',
            'titulo': 'Cálculos usados na deliberação',
            'guarda': 'Os valores de cada cálculo do SISCalculo somado na deliberação.',
            'origem': 'Copiados do SISCalculo no momento em que a deliberação é salva.',
            'quando': 'Ao criar. Os cálculos anteriores da mesma deliberação são apagados e gravados de novo.',
            'uso': 'Mostra na edição quais cálculos compõem o total.',
            'obs': 'Na tela de edição os cálculos aparecem só para leitura.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'PES_TB001_EMPREGADOS', 'categoria': 'APOIO', 'titulo': 'Empregados',
            'guarda': 'Cadastro de empregados, com setor e situação.',
            'origem': 'Tabela de pessoal do portal.',
            'quando': 'Ao abrir a lista.',
            'uso': 'Monta o filtro de analistas com os empregados ativos da GEADI.',
        },
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada deliberação criada, editada ou excluída.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'criar', 'nome': 'Nova deliberação', 'icone': 'fa-plus-circle',
            'quando': 'Quando há um pagamento a deliberar.',
            'etapas': [
                {
                    'titulo': 'Buscar o contrato', 'funcao': 'buscar_dados_contrato',
                    'texto': 'Com o número do contrato, reúne os dados do imóvel, os débitos dos três sistemas e os processos '
                             'judiciais.',
                    'le': _TABELAS_DO_CONTRATO + ['tblProcessoCredito', 'tblProcessoEmgea'],
                },
                {
                    'titulo': 'Listar os cálculos', 'funcao': '_dlp_listar_calculos_siscalculo',
                    'texto': 'Mostra os cálculos do SISCalculo disponíveis para o contrato, por data e índice.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'Somar os escolhidos', 'funcao': '_dlp_consolidar_calculos',
                    'texto': 'Soma os cálculos marcados, todos do mesmo índice, e junta período, prescrição e totais por tipo.',
                    'le': ['MOV_TB031_SISCALCULO_CALCULOS', 'MOV_TB030_SISCALCULO_DADOS', 'MOV_TB032_SISCALCULO_PRESCRICOES',
                           'MOV_TB038_TIPO_PARCELA', 'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'Salvar', 'funcao': 'deliberacao_pagamento_nova',
                    'texto': 'Lê de novo os dados do contrato, grava a deliberação e refaz a lista de cálculos ligados a ela.',
                    'le': _TABELAS_DO_CONTRATO,
                    'grava': [('MOV_TB033_DELIBERACAO_PAGAMENTO', 'grava'),
                              ('MOV_TB062_DELIBERACAO_PAGAMENTO_CALCULOS', 'apaga'),
                              ('MOV_TB062_DELIBERACAO_PAGAMENTO_CALCULOS', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'acompanhar', 'nome': 'Lista, edição e PDF', 'icone': 'fa-edit',
            'quando': 'Para completar as considerações, consultar ou imprimir.',
            'etapas': [
                {
                    'titulo': 'Lista com filtros', 'funcao': 'deliberacao_pagamento',
                    'texto': 'Mostra as deliberações por contrato, analista e status.',
                    'le': ['MOV_TB033_DELIBERACAO_PAGAMENTO', 'PES_TB001_EMPREGADOS'],
                },
                {
                    'titulo': 'Editar', 'funcao': 'deliberacao_pagamento_editar',
                    'texto': 'Atualiza os textos e o status. Os cálculos aparecem só para leitura.',
                    'le': ['MOV_TB033_DELIBERACAO_PAGAMENTO', 'MOV_TB062_DELIBERACAO_PAGAMENTO_CALCULOS'],
                    'grava': [('MOV_TB033_DELIBERACAO_PAGAMENTO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Gerar o PDF', 'funcao': 'deliberacao_pagamento_pdf',
                    'texto': 'Monta o documento com a deliberação e os totais por tipo de parcela.',
                    'le': ['MOV_TB033_DELIBERACAO_PAGAMENTO', 'MOV_TB062_DELIBERACAO_PAGAMENTO_CALCULOS',
                           'MOV_TB031_SISCALCULO_CALCULOS', 'MOV_TB038_TIPO_PARCELA', 'PAR023_INDICES_ECONOMICOS'],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'deliberacao_pagamento_excluir',
                    'texto': 'Apaga a deliberação e os cálculos ligados a ela. A exclusão é definitiva.',
                    'le': ['MOV_TB033_DELIBERACAO_PAGAMENTO'],
                    'grava': [('MOV_TB062_DELIBERACAO_PAGAMENTO_CALCULOS', 'apaga'),
                              ('MOV_TB033_DELIBERACAO_PAGAMENTO', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
