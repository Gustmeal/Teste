# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Depósitos Judiciais (SUFIN).

Colunas, tipos, chaves, linhas e datas são lidos ao vivo do SQL Server
(ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'depositos_judiciais',
    'nome': 'Depósitos Judiciais',
    'icone': 'fa-gavel',
    'endpoint_voltar': 'depositos_judiciais.index',
    'resumo': (
        'Do lançamento do depósito na carteira Institucional até a identificação, o rateio entre contratos e a '
        'conferência com o SISCOR.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: tudo acontece direto na tabela de depósitos.'
    ),

    'arquivos': [
        'app/routes/depositos_judiciais_routes.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'COR_TB001_EXECUCAO_ORCAMENTARIA_SISCOR', 'categoria': 'ENTRADA', 'titulo': 'Execução orçamentária do SISCOR',
            'guarda': 'Os valores executados no SISCOR por mês, unidade, item e natureza.',
            'origem': 'Carga externa. O aplicativo só lê.',
            'quando': 'Já precisa estar carregada para o mês aparecer na Conferência SISCOR.',
            'uso': 'É o lado do SISCOR na conferência. Entram os itens 1432, 1464, 1470, 1471, 1472 e 1473, natureza 3, '
                   'sem a unidade INSTIT.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'DPJ_TB004_DEPOSITOS_SUFIN', 'categoria': 'CADASTRO', 'titulo': 'Depósitos judiciais',
            'guarda': 'Cada depósito ou parte rateada: lançamento RM, datas, valor, memorando, área, carteira, contrato, '
                      'eventos contábeis e situação.',
            'origem': 'Telas Inclusão, Edição e Rateio.',
            'quando': 'A cada inclusão, edição, rateio ou exclusão. O depósito nasce sempre na carteira Institucional.',
            'uso': 'É a tabela central do aplicativo. Alimenta a edição, os relatórios, os alertas e a conferência com o '
                   'SISCOR.',
            'obs': 'NU_LINHA não é automático: o portal pega o maior número entre esta tabela e a DPJ_TB006 e soma 1.',
        },
        {
            'nome': 'DPJ_TB006_PROCESSOS_JUDICIAIS', 'categoria': 'CADASTRO', 'titulo': 'Número do processo',
            'guarda': 'O número do processo judicial de cada depósito.',
            'origem': 'Telas Edição e Rateio.',
            'quando': 'Gravada quando o número do processo é informado. Se o campo for limpo na edição, a linha é apagada.',
            'uso': 'Usa o mesmo NU_LINHA do depósito para mostrar e pesquisar pelo processo.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'DPJ_TB001_AREA', 'categoria': 'PARAMETRO', 'titulo': 'Áreas',
            'guarda': 'O código e o nome das áreas.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada nas telas de inclusão, edição e rateio.',
            'uso': 'Preenche a lista de áreas e mostra o nome na listagem.',
        },
        {
            'nome': 'DPJ_TB002_CENTRO_RESULTADO', 'categoria': 'PARAMETRO', 'titulo': 'Carteiras e centros de resultado',
            'guarda': 'O código do centro de resultado, o nome dele e a carteira.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada em quase todas as telas.',
            'uso': 'Define a carteira do depósito. A carteira decide o evento contábil e se o depósito pode ser excluído.',
            'obs': 'A inclusão só funciona se existir uma carteira com o nome Institucional.',
        },
        {
            'nome': 'PAR_TB020_CALENDARIO', 'categoria': 'PARAMETRO', 'titulo': 'Calendário',
            'guarda': 'Uma linha por dia, com o nome do mês.',
            'origem': 'Tabela corporativa. O aplicativo só lê.',
            'quando': 'Consultada pela rotina de relatórios.',
            'uso': 'Dá o nome do mês da data do SISCOR na DPJ_TB007.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'AUX_VW001_CONTRATOS_CPF', 'categoria': 'VIEW', 'titulo': 'Contratos da EMGEA',
            'guarda': 'Os contratos existentes e a carteira de cada um.',
            'quando': 'Consultada em Verificar Contratos e na rotina de relatórios.',
            'uso': 'Aponta depósitos com contrato que não existe ou que está em carteira diferente da do contrato.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'DPJ_TB010_DEPOSITOS_SUFIN_EXCLUSAO', 'categoria': 'RESULTADO', 'titulo': 'Depósitos excluídos',
            'guarda': 'A cópia do depósito excluído, com o motivo no lugar da observação.',
            'origem': 'Botão Excluir da tela de edição.',
            'quando': 'A cada exclusão, na mesma operação que apaga o depósito da DPJ_TB004.',
            'uso': 'Alimenta a tela Registros Excluídos.',
            'obs': 'Só recebe depósitos da carteira Institucional. O depósito original apagado no rateio múltiplo não vem '
                   'para cá.',
        },
        {
            'nome': 'DPJ_TB007_DJ_RELATORIO', 'categoria': 'RESULTADO', 'titulo': 'Base do relatório',
            'guarda': 'Os depósitos com carteira, processo, ano e mês do SISCOR já preenchidos.',
            'origem': 'Rotina de relatórios.',
            'quando': 'É apagada e refeita inteira a cada execução da rotina.',
            'uso': 'Nenhuma tela do portal lê esta tabela. Os relatórios do portal calculam tudo na hora.',
            'obs': 'A rotina existe, mas a página inicial não tem botão para executá-la. Se ela não for chamada de outra '
                   'forma, os dados ficam parados na última execução.',
        },
        {
            'nome': 'DPJ_TB008_COMPARATIVO_SISCOR', 'categoria': 'RESULTADO', 'titulo': 'Comparativo com o SISCOR',
            'guarda': 'O valor do SISCOR, o valor da base de depósitos e a diferença, por unidade e mês.',
            'origem': 'Rotina de relatórios.',
            'quando': 'É apagada e refeita inteira a cada execução da rotina.',
            'uso': 'Nenhuma tela do portal lê esta tabela. A Conferência SISCOR faz a mesma comparação na hora.',
            'obs': 'Depende da mesma rotina da DPJ_TB007, que hoje não tem botão.',
        },
        {
            'nome': 'DPJ_TB009_ALERTAS_SUFIN', 'categoria': 'RESULTADO', 'titulo': 'Alertas dos depósitos',
            'guarda': 'Depósitos com indício de duplicidade, áreas diferentes para o mesmo contrato, contrato que não é da '
                      'EMGEA ou não apropriado no SISCOR.',
            'origem': 'Rotina de relatórios.',
            'quando': 'É apagada e refeita inteira a cada execução da rotina.',
            'uso': 'Nenhuma tela do portal lê esta tabela.',
            'obs': 'A rotina retira dos alertas uma lista de linhas escrita no próprio código e os contratos do centro 8.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB002_USUARIOS', 'categoria': 'APOIO', 'titulo': 'Usuários do portal',
            'guarda': 'Usuários e perfis de acesso.',
            'origem': 'Gerenciar Usuários.',
            'quando': 'Consultada quando alguém marca um depósito como Em andamento.',
            'uso': 'Localiza o empregado ligado ao usuário.',
        },
        {
            'nome': 'PES_TB001_EMPREGADOS', 'categoria': 'APOIO', 'titulo': 'Empregados',
            'guarda': 'Os empregados, com setor e superintendência.',
            'origem': 'Tabela corporativa. O aplicativo só lê.',
            'quando': 'Consultada quando alguém marca um depósito como Em andamento.',
            'uso': 'Informa qual superintendência está editando o depósito.',
        },
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Função registrar_log.',
            'quando': 'Chamada a cada inclusão, edição, rateio, exclusão, verificação de contratos e execução da rotina.',
            'uso': 'Consulta em Logs de Auditoria.',
            'obs': 'Este aplicativo chama a função com os dados fora de ordem: o texto vai para o campo numérico ENTIDADE_ID. '
                   'Por isso é provável que esses registros não estejam sendo gravados.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'inclusao', 'nome': 'Incluir o depósito', 'icone': 'fa-plus-circle',
            'quando': 'Quando chega um lançamento novo. Tela Inclusão.',
            'etapas': [
                {'titulo': 'Conferir se já existe',
                 'texto': 'O lançamento RM é obrigatório e não pode repetir. Se já existir, a tela mostra o número da linha.',
                 'funcao': 'inclusao',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO', 'DPJ_TB001_AREA']},
                {'titulo': 'Reservar o número da linha',
                 'texto': 'Usa o maior NU_LINHA das duas tabelas, mais 1.',
                 'funcao': 'obter_proximo_nu_linha',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB006_PROCESSOS_JUDICIAIS']},
                {'titulo': 'Gravar na carteira Institucional',
                 'texto': 'O depósito entra com o evento contábil 22607 e sem identificação, contrato, ajuste e data do '
                          'SISCOR.',
                 'funcao': 'inclusao',
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'grava')]},
            ],
        },
        {
            'id': 'edicao', 'nome': 'Identificar e editar', 'icone': 'fa-edit',
            'quando': 'Quando o depósito é identificado ou precisa de correção. Tela Edição.',
            'etapas': [
                {'titulo': 'Localizar o depósito',
                 'texto': 'A lista filtra por contrato, processo, lançamento, carteira, valor, datas e situação. A cor da '
                          'linha é calculada na hora e não fica no banco.',
                 'funcao': 'edicao',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB006_PROCESSOS_JUDICIAIS', 'DPJ_TB002_CENTRO_RESULTADO',
                        'DPJ_TB001_AREA']},
                {'titulo': 'Marcar como Em andamento',
                 'texto': 'Grava a situação e a superintendência de quem está editando, para avisar os outros usuários.',
                 'funcao': 'marcar_em_andamento',
                 'le': ['APK_TB002_USUARIOS', 'PES_TB001_EMPREGADOS'],
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'atualiza')]},
                {'titulo': 'Salvar sem mudar de carteira, ou saindo da Institucional',
                 'texto': 'Atualiza a própria linha. Com a data de identificação preenchida, a situação vira Concluído.',
                 'funcao': 'editar',
                 'le': ['DPJ_TB002_CENTRO_RESULTADO'],
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'atualiza'), ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'grava'),
                           ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'atualiza'), ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'apaga')]},
                {'titulo': 'Salvar trocando uma carteira que não é a Institucional',
                 'texto': 'A linha original não muda. São criadas duas: um estorno com valor negativo na carteira antiga e uma '
                          'linha positiva na carteira nova.',
                 'funcao': 'editar',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB006_PROCESSOS_JUDICIAIS', 'DPJ_TB002_CENTRO_RESULTADO'],
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'grava'), ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'grava')]},
            ],
        },
        {
            'id': 'rateio', 'nome': 'Ratear o valor', 'icone': 'fa-divide',
            'quando': 'Quando o depósito pertence a mais de um contrato. A tela de edição abre o rateio múltiplo.',
            'etapas': [
                {'titulo': 'Rateio múltiplo: dividir todo o valor',
                 'texto': 'Só grava se a soma das partes for igual ao valor original, com tolerância de 1 centavo.',
                 'funcao': 'ratear_multiplo',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB006_PROCESSOS_JUDICIAIS', 'DPJ_TB002_CENTRO_RESULTADO',
                        'DPJ_TB001_AREA'],
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'grava'), ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'grava')]},
                {'titulo': 'Rateio múltiplo: apagar o original',
                 'texto': 'Na mesma operação, apaga de vez o depósito original e o processo dele. Não fica cópia na tabela de '
                          'excluídos.',
                 'funcao': 'ratear_multiplo',
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'apaga'), ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'apaga')]},
                {'titulo': 'Rateio simples: separar só uma parte',
                 'texto': 'Cria uma linha com o valor informado e desconta esse valor do original, que continua existindo.',
                 'funcao': 'ratear',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO', 'DPJ_TB001_AREA'],
                 'grava': [('DPJ_TB004_DEPOSITOS_SUFIN', 'grava'), ('DPJ_TB004_DEPOSITOS_SUFIN', 'atualiza'),
                           ('DPJ_TB006_PROCESSOS_JUDICIAIS', 'grava')]},
            ],
        },
        {
            'id': 'exclusao', 'nome': 'Excluir', 'icone': 'fa-trash-alt',
            'quando': 'Quando um depósito da carteira Institucional foi lançado por engano. O motivo é obrigatório.',
            'etapas': [
                {'titulo': 'Mover para os excluídos',
                 'texto': 'Copia o depósito com o motivo e apaga o original na mesma operação. Outras carteiras são '
                          'bloqueadas.',
                 'funcao': 'excluir',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO'],
                 'grava': [('DPJ_TB010_DEPOSITOS_SUFIN_EXCLUSAO', 'grava'), ('DPJ_TB004_DEPOSITOS_SUFIN', 'apaga')]},
                {'titulo': 'Consultar os excluídos',
                 'texto': 'A tela Registros Excluídos lista tudo o que foi movido.',
                 'funcao': 'excluidos',
                 'le': ['DPJ_TB010_DEPOSITOS_SUFIN_EXCLUSAO']},
            ],
        },
        {
            'id': 'conferencia', 'nome': 'Conferir e acompanhar', 'icone': 'fa-chart-bar',
            'quando': 'A qualquer momento. Estas telas não alteram os depósitos.',
            'etapas': [
                {'titulo': 'Verificar contratos',
                 'texto': 'Procura depósitos com contrato que não existe na view. Quem já tem observação fica de fora.',
                 'funcao': 'verificar_contratos_invalidos',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO', 'AUX_VW001_CONTRATOS_CPF']},
                {'titulo': 'Relatório Depósitos Judiciais',
                 'texto': 'Totais por carteira, identificação e mês, calculados na hora.',
                 'funcao': 'dashboard',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO']},
                {'titulo': 'Conferência SISCOR',
                 'texto': 'Compara, por unidade e mês, o valor do SISCOR com a soma dos depósitos que têm data do SISCOR.',
                 'funcao': 'dashboard',
                 'le': ['COR_TB001_EXECUCAO_ORCAMENTARIA_SISCOR', 'DPJ_TB004_DEPOSITOS_SUFIN']},
            ],
        },
        {
            'id': 'rotina', 'nome': 'Rotina de relatórios', 'icone': 'fa-cogs',
            'quando': 'Existe no código, mas hoje nenhuma tela tem botão para executá-la.',
            'etapas': [
                {'titulo': 'Refazer a base do relatório',
                 'texto': 'Apaga tudo e grava os depósitos com carteira, processo e mês do SISCOR.',
                 'funcao': 'executar_scripts_relatorio',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO', 'DPJ_TB006_PROCESSOS_JUDICIAIS',
                        'PAR_TB020_CALENDARIO'],
                 'grava': [('DPJ_TB007_DJ_RELATORIO', 'apaga'), ('DPJ_TB007_DJ_RELATORIO', 'grava')]},
                {'titulo': 'Refazer o comparativo com o SISCOR',
                 'texto': 'Mesma conta da Conferência SISCOR, só que gravada em tabela.',
                 'funcao': 'executar_scripts_relatorio',
                 'le': ['COR_TB001_EXECUCAO_ORCAMENTARIA_SISCOR', 'DPJ_TB004_DEPOSITOS_SUFIN'],
                 'grava': [('DPJ_TB008_COMPARATIVO_SISCOR', 'apaga'), ('DPJ_TB008_COMPARATIVO_SISCOR', 'grava')]},
                {'titulo': 'Refazer os alertas',
                 'texto': 'Grava os quatro tipos de alerta, um depois do outro, e no fim retira as exceções. Cada parte é '
                          'confirmada separadamente: se uma falhar, as anteriores ficam gravadas.',
                 'funcao': 'executar_scripts_relatorio',
                 'le': ['DPJ_TB004_DEPOSITOS_SUFIN', 'DPJ_TB002_CENTRO_RESULTADO', 'AUX_VW001_CONTRATOS_CPF'],
                 'grava': [('DPJ_TB009_ALERTAS_SUFIN', 'apaga'), ('DPJ_TB009_ALERTAS_SUFIN', 'grava'),
                           ('DPJ_TB009_ALERTAS_SUFIN', 'apaga')]},
            ],
        },
    ],
}
