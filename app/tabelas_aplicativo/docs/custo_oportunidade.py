# -*- coding: utf-8 -*-
"""
Documentação das tabelas do Custo de Oportunidade: captura do DI Futuro na B3,
taxas médias, custo de oportunidade, gráficos e Nota Técnica.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'custo_oportunidade',
    'nome': 'Custo de Oportunidade',
    'icone': 'fa-chart-area',
    'endpoint_voltar': 'custo_oportunidade.index',
    'resumo': (
        'Do arquivo da B3 até o custo de oportunidade. O portal guarda os contratos de DI Futuro de cada pregão, calcula '
        'as taxas médias e gera os gráficos e a Nota Técnica.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição: os meses que faltam são calculados na memória do '
        'portal, antes de gravar.'
    ),

    'arquivos': [
        'app/routes/custo_oportunidade_routes.py',
        'app/models/custo_oportunidade.py',
        'app/models/custo_oportunidade_media.py',
        'app/models/config_custo_oportunidade.py',
        'app/models/mes_instrumento.py',
        'app/models/selic.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'FIN_TB004_GRAFICO_CUSTO_OPORT_TX_JUROS', 'categoria': 'ENTRADA', 'titulo': 'Curvas do gráfico DI Futuro',
            'guarda': 'As cinco curvas do gráfico DI Futuro Suavizada, por pregão e mês.',
            'origem': 'Gravada fora do portal. O aplicativo só lê.',
            'quando': 'Precisa ter o pregão carregado para o gráfico aparecer.',
            'uso': 'Desenha o gráfico DI Futuro Suavizada do pregão escolhido, até a Data Limite.',
            'obs': 'Sem dados para o pregão, o gráfico não aparece na tela.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'FIN_TB001_CUSTO_OPORTUNIDADE', 'categoria': 'CADASTRO', 'titulo': 'Contratos de DI Futuro',
            'guarda': 'O preço médio de cada contrato DI1 por pregão, com a taxa média anual e a mensal.',
            'origem': 'Arquivo da B3, baixado pelo portal ou enviado à mão.',
            'quando': 'A cada carga. Os contratos entram primeiro e as taxas são preenchidas logo depois.',
            'uso': 'É a base de tudo: tabela da tela, médias, gráfico das 12 semanas e Nota Técnica.',
            'obs': 'Contrato que já existe no pregão não é regravado: carregar o mesmo dia de novo não corrige os preços. Os '
                   'meses depois da Data Limite também são salvos, mas ficam fora das telas e dos cálculos.',
        },
        {
            'nome': 'FIN_TB005_SELIC', 'categoria': 'CADASTRO', 'titulo': 'Série da Selic',
            'guarda': 'A meta do COPOM e a Selic mensal e anual de cada mês.',
            'origem': 'Planilha da STN, pelo botão Carregar Dados STN.',
            'quando': 'A cada envio da planilha. A tabela é esvaziada e gravada inteira de novo.',
            'uso': 'Desenha a linha da Selic no gráfico das 12 semanas.',
            'obs': 'A planilha precisa trazer a série completa, porque o que não estiver nela deixa de existir aqui.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE', 'categoria': 'PARAMETRO', 'titulo': 'Data Limite',
            'guarda': 'O último mês considerado nas telas e nos cálculos.',
            'origem': 'Campo Data Limite da própria tela.',
            'quando': 'Ao salvar a Data Limite.',
            'uso': 'Corta a tabela, os gráficos, a média mensal e a Nota Técnica. Sem ela, a carga é bloqueada.',
            'obs': 'Mudar a Data Limite não recalcula as médias já gravadas na FIN_TB003.',
        },
        {
            'nome': 'FIN_TB002_MESES_INSTRUMENTO', 'categoria': 'PARAMETRO', 'titulo': 'Letra de cada mês',
            'guarda': 'A letra usada pela B3 para cada mês do ano.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada a cada carga.',
            'uso': 'Monta o código dos contratos dos meses que a B3 não publicou. Exemplo: DI1N26 é julho de 2026.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'FIN_VW0001_CUSTO_OPORTUNIDADE_12_RECENTES', 'categoria': 'VIEW', 'titulo': 'Os 12 pregões mais recentes',
            'guarda': 'O preço médio por mês dos 12 pregões mais recentes, numerados por semana.',
            'quando': 'Lida toda vez que a tela é aberta.',
            'uso': 'Desenha o gráfico DI Futuro 12 semanas.',
            'obs': 'O gráfico mostra sempre os mais recentes, mesmo quando outro pregão é escolhido no filtro.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS', 'categoria': 'RESULTADO', 'titulo': 'Custo de oportunidade por pregão',
            'guarda': 'A média mensal, o custo de oportunidade anual, a Selic digitada e a marca de reunião do COPOM.',
            'origem': 'Calculada no fim da carga. A Selic e a marca do COPOM são informadas na tela.',
            'quando': 'Uma linha por pregão. Se já existir, a carga atualiza as médias e mantém a Selic e o COPOM.',
            'uso': 'É o resultado que a tela destaca. A marca do COPOM define o pregão de comparação da Nota Técnica.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada carga, envio da Selic, mudança de Data Limite, Selic ou COPOM e a cada Nota Técnica gerada.',
            'uso': 'Consulta em Logs de Auditoria.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'preparar', 'nome': 'Preparar', 'icone': 'fa-sliders-h',
            'quando': 'Antes da primeira carga e sempre que a Data Limite ou a série da Selic mudar.',
            'etapas': [
                {'titulo': 'Definir a Data Limite',
                 'texto': 'Informa o último mês que entra nas telas e nos cálculos. Só muda o corte, não apaga contratos.',
                 'funcao': 'salvar_ano_mes_limite',
                 'le': ['FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE'],
                 'grava': [('FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE', 'grava'),
                           ('FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Enviar a planilha da STN',
                 'texto': 'Esvazia a série da Selic e grava a planilha inteira. Se algo falhar, a série anterior é mantida.',
                 'funcao': 'upload_selic',
                 'grava': [('FIN_TB005_SELIC', 'esvazia'), ('FIN_TB005_SELIC', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'carga', 'nome': 'Carregar o pregão', 'icone': 'fa-robot',
            'quando': 'A cada pregão, pelo robô ou enviando o CSV da B3. Os dois seguem os mesmos passos.',
            'etapas': [
                {'titulo': 'Obter o arquivo da B3',
                 'texto': 'O robô procura o pregão mais recente nos últimos 10 dias. No envio manual, a data é informada na tela. '
                          'Só os contratos DI1 são usados.',
                 'funcao': '_processar_csv',
                 'le': ['FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE', 'FIN_TB002_MESES_INSTRUMENTO']},
                {'titulo': 'Completar os meses e gravar',
                 'texto': 'Monta uma sequência mensal, a partir do mês seguinte ao pregão. Os meses sem preço são calculados '
                          'pelos vizinhos.',
                 'funcao': '_montar_serie_e_inserir',
                 'le': ['FIN_TB001_CUSTO_OPORTUNIDADE'],
                 'grava': [('FIN_TB001_CUSTO_OPORTUNIDADE', 'grava')]},
                {'titulo': 'Calcular a taxa média',
                 'texto': 'Para cada mês, faz a média do preço nos 12 pregões mais recentes da base e grava no pregão carregado.',
                 'funcao': '_recalcular_taxa_media',
                 'le': ['FIN_TB001_CUSTO_OPORTUNIDADE'],
                 'grava': [('FIN_TB001_CUSTO_OPORTUNIDADE', 'atualiza')]},
                {'titulo': 'Converter para taxa mensal',
                 'texto': 'Transforma a taxa média anual na taxa mensal equivalente, com juros compostos.',
                 'funcao': '_calcular_taxa_media_mensal',
                 'le': ['FIN_TB001_CUSTO_OPORTUNIDADE'],
                 'grava': [('FIN_TB001_CUSTO_OPORTUNIDADE', 'atualiza')]},
                {'titulo': 'Gravar o custo de oportunidade',
                 'texto': 'Tira a média das taxas mensais até a Data Limite e converte de volta para taxa anual. Esse é o custo '
                          'de oportunidade.',
                 'funcao': '_calcular_e_salvar_media_mensal_pregao',
                 'le': ['FIN_TB001_CUSTO_OPORTUNIDADE', 'FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE'],
                 'grava': [('FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS', 'grava'),
                           ('FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'completar', 'nome': 'Completar o pregão', 'icone': 'fa-pen',
            'quando': 'Depois da carga. O pregão precisa já existir na tabela de médias.',
            'etapas': [
                {'titulo': 'Informar a Selic do pregão',
                 'texto': 'O valor é digitado. Deixar em branco apaga a taxa informada.',
                 'funcao': 'salvar_tx_selic',
                 'le': ['FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS'],
                 'grava': [('FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Marcar a reunião do COPOM',
                 'texto': 'O botão liga e desliga a marca. Sem nenhum pregão marcado, a Nota Técnica não é gerada.',
                 'funcao': 'marcar_reuniao',
                 'le': ['FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS'],
                 'grava': [('FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'consultar', 'nome': 'Consultar e gerar a nota', 'icone': 'fa-file-pdf',
            'quando': 'Sempre que precisar. Tudo respeita a Data Limite do momento, menos as médias, que ficam como foram '
                      'gravadas.',
            'etapas': [
                {'titulo': 'Ver a tabela e as médias',
                 'texto': 'Mostra os contratos do pregão escolhido, o custo de oportunidade e as últimas 12 médias.',
                 'funcao': 'index',
                 'le': ['FIN_TB001_CUSTO_OPORTUNIDADE', 'FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS',
                        'FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE']},
                {'titulo': 'Gráfico DI Futuro Suavizada',
                 'texto': 'Desenha as cinco curvas do pregão escolhido.',
                 'funcao': '_montar_grafico_di_futuro',
                 'le': ['FIN_TB004_GRAFICO_CUSTO_OPORT_TX_JUROS', 'FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE']},
                {'titulo': 'Gráfico DI Futuro 12 semanas',
                 'texto': 'Desenha uma curva por pregão e a linha da Selic.',
                 'funcao': '_montar_grafico_di_12_semanas',
                 'le': ['FIN_VW0001_CUSTO_OPORTUNIDADE_12_RECENTES', 'FIN_TB005_SELIC',
                        'FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE']},
                {'titulo': 'Gerar a Nota Técnica',
                 'texto': 'O PDF compara o pregão escolhido com o último marcado como COPOM, mês a mês.',
                 'funcao': 'gerar_nota_tecnica',
                 'le': ['FIN_TB001_CUSTO_OPORTUNIDADE', 'FIN_TB003_CUSTO_OPORTUNIDADE_MEDIAS',
                        'FIN_TB006_CONFIG_CUSTO_OPORTUNIDADE'],
                 'grava': [('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
    ],
}
