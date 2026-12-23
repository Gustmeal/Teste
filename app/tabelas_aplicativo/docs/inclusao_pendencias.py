# -*- coding: utf-8 -*-
"""
Documentação das tabelas da Inclusão de Pendências (rotas em caixa_emgea_routes.py).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'inclusao_pendencias',
    'nome': 'Inclusão de Pendências',
    'icone': 'fa-money-check-alt',
    'endpoint_voltar': 'caixa_emgea.index',
    'resumo': (
        'Cadastro das pendências entre CAIXA e EMGEA: contrato, valor da falha, devedor, documentos e situação de cada uma.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: o formulário grava direto nas tabelas finais.'
    ),

    'arquivos': [
        'app/routes/caixa_emgea_routes.py',
        'app/models/caixa_emgea.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS
    # =================================================================
    'tabelas': [
        # ---------------- Cadastro ----------------
        {
            'nome': 'PEN_TB015_TABELA_COMPLETA', 'categoria': 'CADASTRO', 'titulo': 'Pendências',
            'guarda': 'Uma linha por pendência, com contrato, valor da falha, devedor, ofício, memorando, processo SEI, datas '
                      'e situação.',
            'origem': 'Formulário de Novo Registro e de edição.',
            'quando': 'Ao incluir, editar ou excluir.',
            'uso': 'Alimenta a lista, a checagem de duplicidade e as opções de devedor do formulário.',
            'obs': 'O número do registro é o maior existente mais 1. VR_REAL repete o valor da falha, negativo quando o devedor '
                   'é a EMGEA. A exclusão só preenche DELETED_AT e o usuário. ID_CONTABILIZADO é informado apenas na edição, e '
                   'NO_ARQUIVO_RETENCAO é gravado por outro processo.',
        },
        {
            'nome': 'PEN_TB005_OBSERVACOES', 'categoria': 'CADASTRO', 'titulo': 'Observações',
            'guarda': 'O texto da observação e o número da pendência a que pertence.',
            'origem': 'Campo Observação do formulário.',
            'quando': 'Ao salvar com o campo preenchido.',
            'uso': 'Mostra a observação atual na edição.',
            'obs': 'Cada gravação cria uma linha nova, e a pendência passa a apontar para ela. As anteriores continuam na tabela.',
        },
        {
            'nome': 'PEN_TB006_ESPECIFICACAO_FALHA', 'categoria': 'CADASTRO', 'titulo': 'Especificações da falha',
            'guarda': 'O texto que detalha a falha e o número da pendência a que pertence.',
            'origem': 'Campo Especificação do formulário.',
            'quando': 'Ao salvar com o campo preenchido.',
            'uso': 'Mostra a especificação atual na edição.',
            'obs': 'Funciona como a de observações: cada gravação cria uma linha nova.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'PEN_TB001_OCORRENCIAS', 'categoria': 'PARAMETRO', 'titulo': 'Tipos de ocorrência',
            'guarda': 'Código e descrição das ocorrências.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir a lista e o formulário.',
            'uso': 'Monta a escolha da ocorrência e mostra o nome dela na lista.',
        },
        {
            'nome': 'PEN_TB003_STATUS_OCORRENCIA', 'categoria': 'PARAMETRO', 'titulo': 'Situações da pendência',
            'guarda': 'Código e descrição das situações.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir a lista e o formulário.',
            'uso': 'Monta a escolha do status e mostra o nome dele na lista.',
        },
        {
            'nome': 'PEN_TB007_CARTEIRAS', 'categoria': 'PARAMETRO', 'titulo': 'Carteiras',
            'guarda': 'Código e descrição das carteiras.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir a lista e o formulário.',
            'uso': 'Monta a escolha da carteira e mostra o nome dela na lista.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # O FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'incluir', 'nome': 'Incluir', 'icone': 'fa-plus-circle',
            'quando': 'Quando surge uma pendência nova.',
            'etapas': [
                {
                    'titulo': 'Procurar duplicidade', 'funcao': 'verificar_duplicidade',
                    'texto': 'Procura outra pendência ativa com o mesmo contrato e o mesmo valor. Se houver, só grava depois da '
                             'confirmação e marca INDICIO_DUPLIC.',
                    'le': ['PEN_TB015_TABELA_COMPLETA'],
                },
                {
                    'titulo': 'Gravar a observação', 'funcao': 'criar_observacao',
                    'texto': 'Se o campo foi preenchido, cria a observação e guarda o número dela.',
                    'le': ['PEN_TB005_OBSERVACOES'],
                    'grava': [('PEN_TB005_OBSERVACOES', 'grava')],
                },
                {
                    'titulo': 'Gravar a especificação', 'funcao': 'criar_especificacao',
                    'texto': 'Se o campo foi preenchido, cria a especificação e guarda o número dela.',
                    'le': ['PEN_TB006_ESPECIFICACAO_FALHA'],
                    'grava': [('PEN_TB006_ESPECIFICACAO_FALHA', 'grava')],
                },
                {
                    'titulo': 'Gravar a pendência', 'funcao': 'novo',
                    'texto': 'Grava a pendência com os números dos textos criados. Tudo é confirmado junto: se der erro, nada '
                             'fica gravado.',
                    'le': ['PEN_TB001_OCORRENCIAS', 'PEN_TB003_STATUS_OCORRENCIA', 'PEN_TB007_CARTEIRAS'],
                    'grava': [('PEN_TB015_TABELA_COMPLETA', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'manter', 'nome': 'Consultar e manter', 'icone': 'fa-edit',
            'quando': 'No acompanhamento das pendências.',
            'etapas': [
                {
                    'titulo': 'Lista', 'funcao': 'index',
                    'texto': 'Mostra as pendências não excluídas com os nomes de ocorrência, status e carteira. Os filtros são '
                             'aplicados na própria tela.',
                    'le': ['PEN_TB015_TABELA_COMPLETA', 'PEN_TB001_OCORRENCIAS', 'PEN_TB003_STATUS_OCORRENCIA',
                           'PEN_TB007_CARTEIRAS'],
                },
                {
                    'titulo': 'Editar', 'funcao': 'editar',
                    'texto': 'Confere a duplicidade com as outras pendências, atualiza os campos e cria novas linhas de '
                             'observação e especificação quando esses campos estão preenchidos.',
                    'le': ['PEN_TB015_TABELA_COMPLETA', 'PEN_TB005_OBSERVACOES', 'PEN_TB006_ESPECIFICACAO_FALHA',
                           'PEN_TB001_OCORRENCIAS', 'PEN_TB003_STATUS_OCORRENCIA', 'PEN_TB007_CARTEIRAS'],
                    'grava': [('PEN_TB005_OBSERVACOES', 'grava'), ('PEN_TB006_ESPECIFICACAO_FALHA', 'grava'),
                              ('PEN_TB015_TABELA_COMPLETA', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'excluir',
                    'texto': 'Marca a pendência como excluída, com a data e o usuário. A linha continua no banco.',
                    'le': ['PEN_TB015_TABELA_COMPLETA'],
                    'grava': [('PEN_TB015_TABELA_COMPLETA', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
