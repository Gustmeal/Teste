# -*- coding: utf-8 -*-
"""
Documentação das tabelas do Boletim Financeiro e das telas que ficam dentro
dele: importação, cotas, índices ANBIMA, bloqueios judiciais, composição dos
fundos, auditoria e Relatório de Gestão.

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'boletim_financeiro',
    'nome': 'Boletim Financeiro',
    'icone': 'fa-file-invoice-dollar',
    'endpoint_voltar': 'boletim_financeiro.index',
    'tema': 'azul',
    'resumo': (
        'Da importação do Boletim e dos dados dos fundos até o Relatório de Gestão. As telas alimentam as tabelas, as '
        'views do SQL Server fazem as contas e o relatório é montado na hora.'
    ),
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas temporárias nem de transição, e o relatório pronto não é gravado em nenhuma '
        'tabela.'
    ),

    'arquivos': [
        'app/routes/boletim_financeiro_routes.py',
        'app/routes/cotas_fundos_routes.py',
        'app/routes/indices_anbima_routes.py',
        'app/routes/bloqueios_judiciais_routes.py',
        'app/routes/composicao_fundos_routes.py',
        'app/routes/relatorio_gestao_routes.py',
        'app/models/boletim_financeiro.py',
        'app/models/estrutura_boletim.py',
        'app/models/cotas_fundos.py',
        'app/models/indices_anbima.py',
        'app/models/quadro_rentabilidade.py',
        'app/models/relatorio_gestao_item.py',
        'app/models/relatorio_consideracoes_item.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS E VIEWS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'FIN_TB020_BOLETIM_FINANCEIRO', 'categoria': 'ENTRADA', 'titulo': 'Boletim por mês e linha',
            'guarda': 'O valor executado de cada linha do Boletim em cada mês.',
            'origem': 'Gravada fora do portal. Nenhuma tela do aplicativo grava aqui.',
            'quando': 'Já precisa ter o mês carregado antes dos testes da Auditoria.',
            'uso': 'É a referência dos testes: o maior mês daqui define o mês que os outros dados precisam ter.',
            'obs': 'A tela Importar Boletim cita esta tabela nas mensagens, mas grava na FIN_TB021.',
        },
        {
            'nome': 'COR_TB001_EXECUCAO_ORCAMENTARIA_SISCOR', 'categoria': 'ENTRADA', 'titulo': 'Execução orçamentária do SISCOR',
            'guarda': 'Os valores executados no SISCOR por mês, unidade e item.',
            'origem': 'Carga externa. O aplicativo só lê.',
            'quando': 'Já precisa ter o mês carregado antes do teste Siscor x Boletim.',
            'uso': 'É o outro lado do teste que libera o relatório. Também mostra os itens sem vínculo com o Boletim.',
        },
        {
            'nome': 'FIN_TB023_RG_SUMARIO', 'categoria': 'ENTRADA', 'titulo': 'Frases do Sumário Executivo',
            'guarda': 'Os trechos de texto e os valores do Sumário, por mês.',
            'origem': 'Gravada fora do portal. O aplicativo só lê.',
            'quando': 'Já precisa ter o mês antes de abrir o relatório.',
            'uso': 'Monta o texto do Sumário Executivo na tela. O mês mais recente vira o mês das considerações.',
        },
        {
            'nome': 'FIN_TB023_RELATORIO_GESTAO_SUMARIO', 'categoria': 'ENTRADA', 'titulo': 'Valores do Sumário no PDF',
            'guarda': 'Os valores numerados que entram no lugar dos números do texto padrão do Sumário.',
            'origem': 'Gravada fora do portal. O aplicativo só lê.',
            'quando': 'Consultada ao gerar o relatório completo em PDF.',
            'uso': 'Monta o texto do Sumário no PDF.',
            'obs': 'A tela do Sumário usa outra tabela, a FIN_TB023_RG_SUMARIO. Se só uma delas for atualizada, a tela e o '
                   'PDF mostram números diferentes.',
        },
        {
            'nome': 'FIN_TB025_RELATORIO_GESTAO_CONSIDERACOES', 'categoria': 'ENTRADA', 'titulo': 'Frases das Considerações',
            'guarda': 'Os trechos de texto e os valores das Considerações, por mês, item e subitem.',
            'origem': 'Gravada fora do portal. O aplicativo só lê.',
            'quando': 'Já precisa ter o mês antes de abrir o relatório.',
            'uso': 'Monta a página Considerações do relatório.',
        },
        {
            'nome': 'FIN_TB031_QUADROS_RETABILIDADE', 'categoria': 'ENTRADA', 'titulo': 'Rentabilidade dos fundos por mês',
            'guarda': 'A rentabilidade mensal e a comparação com IRF-M 1 e TMS de cada fundo.',
            'origem': 'Gravada fora do portal. O aplicativo só lê.',
            'quando': 'Já precisa ter o mês antes de abrir o relatório.',
            'uso': 'Alimenta as três páginas de Rentabilidade do relatório.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'FIN_TB021_SALDO_CONTAS_BF', 'categoria': 'CADASTRO', 'titulo': 'Saldos importados do Boletim',
            'guarda': 'O saldo de cada conta e aplicação por mês, lido do Excel do Boletim.',
            'origem': 'Tela Importar Boletim.',
            'quando': 'A cada importação. Apaga os meses que estão no arquivo e grava de novo, do primeiro ao último mês com '
                      'dados.',
            'uso': 'A soma dela é comparada com a linha 61 do Boletim no teste de saldo da Auditoria.',
            'obs': 'Só entram as linhas abaixo de SALDO FINAL DE CAIXA. Totais, aplicações realizadas e resgates efetuados '
                   'ficam de fora.',
        },
        {
            'nome': 'FIN_TB018_VINCULO_ITEM_BOLETIM_FINANCEIRO', 'categoria': 'CADASTRO', 'titulo': 'Item do SISCOR x linha do Boletim',
            'guarda': 'Em qual linha do Boletim entra cada item do SISCOR, por mês.',
            'origem': 'As linhas são criadas fora do portal. A Auditoria preenche o vínculo que falta.',
            'quando': 'Atualizada ao salvar os vínculos na Auditoria.',
            'uso': 'Itens sem vínculo explicam diferenças entre o SISCOR e o Boletim.',
            'obs': 'O portal só atualiza linhas que já existem. Se o item não estiver na tabela, a tela avisa e não grava.',
        },
        {
            'nome': 'FIN_TB026_COTAS_FUNDOS_INVESTIMENTOS_BB_FAE2', 'categoria': 'CADASTRO', 'titulo': 'Cotas do BB FAE 2',
            'guarda': 'A cota do dia, a variação, os saldos e as movimentações das três contas do fundo.',
            'origem': 'Tela Entrada de Cotas.',
            'quando': 'Um registro por dia, sempre no dia seguinte ao último gravado.',
            'uso': 'Alimenta a rentabilidade calculada na tela Entrada de Cotas.',
            'obs': 'A primeira linha precisa ser criada direto no banco. A tela só continua a sequência.',
        },
        {
            'nome': 'FIN_TB027_COTAS_FUNDOS_INVESTIMENTOS_BB_EXCLUSIVO', 'categoria': 'CADASTRO', 'titulo': 'Cotas do BB Exclusivo',
            'guarda': 'A cota do dia, a variação, os saldos e as movimentações do fundo.',
            'origem': 'Tela Entrada de Cotas.',
            'quando': 'Um registro por dia, sempre no dia seguinte ao último gravado.',
            'uso': 'Alimenta a rentabilidade calculada na tela Entrada de Cotas.',
        },
        {
            'nome': 'FIN_TB028_COTAS_FUNDOS_INVESTIMENTOS_CAIXA_EXCLUSIVO_XXI', 'categoria': 'CADASTRO',
            'titulo': 'Cotas do Caixa Exclusivo XXI',
            'guarda': 'A cota do dia, a variação, os saldos e as movimentações do fundo.',
            'origem': 'Tela Entrada de Cotas.',
            'quando': 'Um registro por dia, sempre no dia seguinte ao último gravado.',
            'uso': 'Alimenta a rentabilidade calculada na tela Entrada de Cotas.',
        },
        {
            'nome': 'FIN_TB030_INDICES_AMBIMA', 'categoria': 'CADASTRO', 'titulo': 'Índice IRF-M 1 da ANBIMA',
            'guarda': 'As variações do índice no dia, no mês, no ano, em 12 e em 24 meses.',
            'origem': 'Site da ANBIMA, pela tela Índices ANBIMA.',
            'quando': 'Ao importar uma data. Se a data já existir, os valores são atualizados.',
            'uso': 'Guarda o índice de comparação dos fundos.',
        },
        {
            'nome': 'FIN_TB022_BLOQUEIOS_JUDICIAIS', 'categoria': 'CADASTRO', 'titulo': 'Bloqueios judiciais',
            'guarda': 'Cada bloqueio com data, valor, conta, processo, vara, autor, desbloqueio, memorandos e ordem.',
            'origem': 'Tela Bloqueios Judiciais.',
            'quando': 'Ao incluir, editar ou liberar parte de um bloqueio.',
            'uso': 'Alimenta a lista, o Bloqueio Diário e as planilhas.',
            'obs': 'O portal trata a tabela como sem chave: a linha é localizada pelos valores originais. Linhas idênticas são '
                   'alteradas juntas, e a tela avisa quantas foram.',
        },
        {
            'nome': 'FIN_TB032_COMPOSICAO_FUNDOS_INVESTIMENTOS', 'categoria': 'CADASTRO', 'titulo': 'Composição dos fundos',
            'guarda': 'O valor de cada ativo e item de cada fundo, por mês.',
            'origem': 'Tela Composição dos Fundos.',
            'quando': 'Ao incluir ou editar um lançamento. A mesma combinação não pode ser incluída duas vezes.',
            'uso': 'Monta o quadro de ativos por fundo da própria tela.',
        },
        {
            'nome': 'FIN_TB033_OBS_SUMARIO', 'categoria': 'CADASTRO', 'titulo': 'Considerações escritas no Sumário',
            'guarda': 'As observações digitadas para o mês, com o responsável e a data.',
            'origem': 'Tela Sumário Executivo.',
            'quando': 'Ao incluir ou excluir uma consideração. A exclusão só preenche DELETED_AT.',
            'uso': 'Aparece no Sumário da tela e no PDF. Só quem escreveu, um admin ou um moderador pode excluir.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'FIN_TB019_ESTRUTURA_BOLETIM', 'categoria': 'PARAMETRO', 'titulo': 'Estrutura do Boletim',
            'guarda': 'O número fixo e o nome de cada linha do Boletim.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada na importação e nos vínculos da Auditoria.',
            'uso': 'Dá o número de linha a cada natureza do Excel, comparando pelo nome. Quando o nome se repete, vale a ordem '
                   'em que aparece.',
            'obs': 'Natureza do Excel que não existe aqui é ignorada, e a tela lista quais foram.',
        },
        {
            'nome': 'AUX_TB004_CALENDARIO', 'categoria': 'PARAMETRO', 'titulo': 'Calendário de dias úteis',
            'guarda': 'Uma linha por data, indicando se é dia útil.',
            'origem': 'Tabela auxiliar. O aplicativo só lê.',
            'quando': 'Consultada na Entrada de Cotas.',
            'uso': 'Em dia não útil, as cotas repetem o dia anterior com variação zero. Em dia útil, a cota precisa ser '
                   'digitada.',
        },
        {
            'nome': 'PAR_TB027_CONTAS_EMGEA', 'categoria': 'PARAMETRO', 'titulo': 'Contas da EMGEA',
            'guarda': 'O código e a descrição das contas.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada ao abrir a tela Bloqueios Judiciais.',
            'uso': 'Preenche a lista de contas do bloqueio.',
        },
        {
            'nome': 'PAR_TB028_FUNDOS_INVESTIMENTOS', 'categoria': 'PARAMETRO', 'titulo': 'Fundos de investimento',
            'guarda': 'O código e o nome dos fundos.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada ao abrir a Composição dos Fundos.',
            'uso': 'Preenche a lista de fundos.',
        },
        {
            'nome': 'PAR_TB029_ATIVOS_FI', 'categoria': 'PARAMETRO', 'titulo': 'Ativos dos fundos',
            'guarda': 'O código e o nome dos ativos.',
            'origem': 'Mantida fora do aplicativo. O aplicativo só lê.',
            'quando': 'Consultada ao abrir a Composição dos Fundos.',
            'uso': 'Preenche a lista de ativos.',
        },
        {
            'nome': 'PAR_TB030_ITENS_ATIVOS_FI', 'categoria': 'PARAMETRO', 'titulo': 'Itens dos ativos',
            'guarda': 'O código e o nome dos itens de cada ativo.',
            'origem': 'Tela Composição dos Fundos, em novo item.',
            'quando': 'Gravada ao criar um item. O código é gerado pelo banco.',
            'uso': 'Preenche a lista de itens.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'FIN_VW032_RELATORIO_GESTAO_AUDITORIA_ATUALIZACOES', 'categoria': 'VIEW', 'titulo': 'O que já foi atualizado',
            'guarda': 'O último mês carregado de cada dado que o relatório usa.',
            'quando': 'Lida ao abrir a Auditoria e no teste Siscor x Boletim.',
            'uso': 'O relatório só é liberado se todos os itens estiverem no mesmo mês do Boletim.',
        },
        {
            'nome': 'FIN_VW013_GRAFICO_INGRESSOS_SUMARIO_RG', 'categoria': 'VIEW', 'titulo': 'Gráfico de ingressos do Sumário',
            'guarda': 'Os ingressos por item, mês a mês.',
            'quando': 'Lida ao abrir o Sumário Executivo e o PDF.',
            'uso': 'Desenha o gráfico de ingressos, só com o ano mais recente.',
        },
        {
            'nome': 'FIN_VW014_GRAFICO_SAIDAS_SUMARIO_RG', 'categoria': 'VIEW', 'titulo': 'Gráfico de saídas do Sumário',
            'guarda': 'As saídas por item, mês a mês.',
            'quando': 'Lida ao abrir o Sumário Executivo e o PDF.',
            'uso': 'Desenha o gráfico de saídas, só com o ano mais recente.',
        },
        {
            'nome': 'FIN_VW030_QUADRO_COMPARATIVO_SUMARIO', 'categoria': 'VIEW', 'titulo': 'Quadro comparativo dos fundos',
            'guarda': 'A rentabilidade acumulada de cada fundo ao lado do IRF-M 1 e da TMS.',
            'quando': 'Lida ao abrir o Sumário Executivo e o PDF.',
            'uso': 'Monta o quadro de rentabilidade do Sumário.',
        },
        {
            'nome': 'FIN_VW031_RELATORIO_GESTAO_RESULTADO_FINANCEIRO', 'categoria': 'VIEW', 'titulo': 'Resultado financeiro',
            'guarda': 'Mês atual, mês anterior, acumulado, ano anterior e variações de cada natureza.',
            'quando': 'Lida ao abrir a página Resultado Financeiro e o PDF.',
            'uso': 'Monta a tabela do Resultado Financeiro. O mês mais recente daqui é o mês do PDF.',
        },
        {
            'nome': 'FIN_VW015_GRAFICO_INGRESSOS_CONSIDERACOES_RG', 'categoria': 'VIEW', 'titulo': 'Gráfico de ingressos das Considerações',
            'guarda': 'Os ingressos operacionais por item, mês a mês.',
            'quando': 'Lida ao abrir as Considerações e o PDF.',
            'uso': 'Desenha o gráfico de ingressos das Considerações.',
        },
        {
            'nome': 'FIN_VW016_GRAFICO_SAIDAS_CONSIDERACOES_RG', 'categoria': 'VIEW', 'titulo': 'Gráfico de saídas das Considerações',
            'guarda': 'Os desembolsos operacionais por item, mês a mês.',
            'quando': 'Lida ao abrir as Considerações e o PDF.',
            'uso': 'Desenha o gráfico de desembolsos das Considerações.',
        },
        {
            'nome': 'FIN_VW023_DISPONIBILIDADES_CONTAS_EMGEA', 'categoria': 'VIEW', 'titulo': 'Disponibilidades por conta',
            'guarda': 'O saldo mensal das contas correntes, dos três fundos e o total.',
            'quando': 'Lida ao abrir Disponibilidades e o PDF.',
            'uso': 'Monta a tabela e o gráfico de Disponibilidades.',
        },
        {
            'nome': 'FIN_VW025_DISPONIBILIDADES_BLOQUEIOS_JUDICIAIS_TEXTO', 'categoria': 'VIEW', 'titulo': 'Texto dos bloqueios',
            'guarda': 'Os trechos de texto e os valores sobre bloqueios judiciais.',
            'quando': 'Lida ao abrir Disponibilidades e o PDF.',
            'uso': 'Monta o texto de bloqueios da página Disponibilidades.',
        },
        {
            'nome': 'FIN_VW027_COMPOSICAO_FI', 'categoria': 'VIEW', 'titulo': 'Composição dos fundos no relatório',
            'guarda': 'O volume e o percentual de LFT, NTN-F, OC e LTN de cada fundo, por mês.',
            'quando': 'Lida ao abrir as páginas de Composição e o PDF.',
            'uso': 'Monta as três páginas de Composição do relatório.',
            'obs': 'Os percentuais da view dão erro de divisão por zero quando o total do mês é zero. O PDF calcula os '
                   'percentuais no portal e não passa por isso. As páginas separadas ainda usam os da view.',
        },
        {
            'nome': 'FIN_VW026_TITULOS_CUSTODIADOS_RG', 'categoria': 'VIEW', 'titulo': 'Títulos CVS custodiados',
            'guarda': 'A quantidade e o valor dos títulos por tipo, em cada data de posição.',
            'quando': 'Lida ao abrir Títulos Consolidados BB e o PDF.',
            'uso': 'Monta a página de títulos, com a posição mais recente.',
        },
        {
            'nome': 'FIN_VW033_BLOQUEIOS_JUDICIAIS_PLANILHA', 'categoria': 'VIEW', 'titulo': 'Bloqueios em vigor',
            'guarda': 'Os bloqueios que ainda estão em vigor, na ordem das contas.',
            'quando': 'Lida ao abrir ou exportar a planilha de bloqueios.',
            'uso': 'Monta a planilha Bloqueios Judiciais em Vigor, na tela e no Excel.',
        },
        {
            'nome': 'FIN_VW034_PERFORMANCE_DIARIA_FUNDOS', 'categoria': 'VIEW', 'titulo': 'Performance diária dos fundos',
            'guarda': 'A cota e a variação dos três fundos, a Selic e o índice da ANBIMA, dia a dia.',
            'quando': 'Lida ao baixar o Excel de performance.',
            'uso': 'Monta o Excel de performance: o ano atual por mês e os anteriores só com o acumulado.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada importação, inclusão, edição, vínculo e liberação parcial. Consultar o relatório não gera '
                      'registro aqui.',
            'uso': 'Consulta em Logs de Auditoria.',
        },
    ],

    'temporarias': [],

    # =================================================================
    # FLUXO
    # =================================================================
    'processos': [
        {
            'id': 'importar', 'nome': 'Importar o Boletim', 'icone': 'fa-file-excel',
            'quando': 'Todo mês, quando o Excel do Boletim fica pronto.',
            'etapas': [
                {'titulo': 'Ler o Excel',
                 'texto': 'Localiza o ano, os meses e as linhas abaixo de SALDO FINAL DE CAIXA. Linhas verdes, de total, ficam '
                          'de fora.',
                 'funcao': '_processar_excel_boletim',
                 'le': ['FIN_TB019_ESTRUTURA_BOLETIM']},
                {'titulo': 'Substituir os meses do arquivo',
                 'texto': 'Apaga os meses que vieram no Excel e grava de novo. Se algo falhar, nada muda.',
                 'funcao': '_processar_excel_boletim',
                 'grava': [('FIN_TB021_SALDO_CONTAS_BF', 'apaga'), ('FIN_TB021_SALDO_CONTAS_BF', 'grava'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'cotas', 'nome': 'Lançar cotas e índices', 'icone': 'fa-chart-line',
            'quando': 'Todo dia, ou de uma vez para os dias que faltam.',
            'etapas': [
                {'titulo': 'Gravar a cota do próximo dia',
                 'texto': 'A data é sempre a seguinte à última. A variação é calculada pelo portal. Em dia não útil, repete o '
                          'dia anterior.',
                 'funcao': 'salvar',
                 'le': ['AUX_TB004_CALENDARIO', 'FIN_TB026_COTAS_FUNDOS_INVESTIMENTOS_BB_FAE2',
                        'FIN_TB027_COTAS_FUNDOS_INVESTIMENTOS_BB_EXCLUSIVO',
                        'FIN_TB028_COTAS_FUNDOS_INVESTIMENTOS_CAIXA_EXCLUSIVO_XXI'],
                 'grava': [('FIN_TB026_COTAS_FUNDOS_INVESTIMENTOS_BB_FAE2', 'grava'),
                           ('FIN_TB027_COTAS_FUNDOS_INVESTIMENTOS_BB_EXCLUSIVO', 'grava'),
                           ('FIN_TB028_COTAS_FUNDOS_INVESTIMENTOS_CAIXA_EXCLUSIVO_XXI', 'grava'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Corrigir um dia já gravado',
                 'texto': 'Altera os valores da data escolhida. A variação dos dias seguintes não é recalculada.',
                 'funcao': 'salvar_edicao_data',
                 'grava': [('FIN_TB026_COTAS_FUNDOS_INVESTIMENTOS_BB_FAE2', 'atualiza'),
                           ('FIN_TB027_COTAS_FUNDOS_INVESTIMENTOS_BB_EXCLUSIVO', 'atualiza'),
                           ('FIN_TB028_COTAS_FUNDOS_INVESTIMENTOS_CAIXA_EXCLUSIVO_XXI', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Importar o índice da ANBIMA',
                 'texto': 'Busca o IRF-M 1 da data no site da ANBIMA. Se a data já existir, atualiza.',
                 'funcao': 'importar',
                 'le': ['FIN_TB030_INDICES_AMBIMA'],
                 'grava': [('FIN_TB030_INDICES_AMBIMA', 'grava'), ('FIN_TB030_INDICES_AMBIMA', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Ver a rentabilidade e baixar o Excel',
                 'texto': 'A rentabilidade compara o dia com o anterior. O Excel traz a performance diária. Só leitura.',
                 'funcao': 'performance_excel',
                 'le': ['FIN_VW034_PERFORMANCE_DIARIA_FUNDOS', 'FIN_TB026_COTAS_FUNDOS_INVESTIMENTOS_BB_FAE2',
                        'FIN_TB027_COTAS_FUNDOS_INVESTIMENTOS_BB_EXCLUSIVO',
                        'FIN_TB028_COTAS_FUNDOS_INVESTIMENTOS_CAIXA_EXCLUSIVO_XXI']},
            ],
        },
        {
            'id': 'bloqueios', 'nome': 'Controlar os bloqueios', 'icone': 'fa-gavel',
            'quando': 'Quando chega um bloqueio ou desbloqueio.',
            'etapas': [
                {'titulo': 'Incluir o bloqueio',
                 'texto': 'Pode ser vinculado a outros do mesmo processo. Nesse caso, todos recebem o mesmo código de ordem.',
                 'funcao': 'incluir',
                 'le': ['PAR_TB027_CONTAS_EMGEA', 'FIN_TB022_BLOQUEIOS_JUDICIAIS'],
                 'grava': [('FIN_TB022_BLOQUEIOS_JUDICIAIS', 'grava'), ('FIN_TB022_BLOQUEIOS_JUDICIAIS', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Editar ou desbloquear tudo',
                 'texto': 'O desbloqueio total é feito na edição, informando a data de desbloqueio.',
                 'funcao': 'editar',
                 'grava': [('FIN_TB022_BLOQUEIOS_JUDICIAIS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Liberar só uma parte',
                 'texto': 'Desconta o valor do bloqueio original e cria outra linha, já desbloqueada, com a parte liberada.',
                 'funcao': 'liberar_parcial',
                 'le': ['FIN_TB022_BLOQUEIOS_JUDICIAIS'],
                 'grava': [('FIN_TB022_BLOQUEIOS_JUDICIAIS', 'atualiza'), ('FIN_TB022_BLOQUEIOS_JUDICIAIS', 'grava'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Consultar o dia e a planilha',
                 'texto': 'O Bloqueio Diário lê a tabela. A planilha de bloqueios em vigor lê a view.',
                 'funcao': 'planilha',
                 'le': ['FIN_TB022_BLOQUEIOS_JUDICIAIS', 'FIN_VW033_BLOQUEIOS_JUDICIAIS_PLANILHA']},
            ],
        },
        {
            'id': 'composicao', 'nome': 'Informar a composição', 'icone': 'fa-layer-group',
            'quando': 'Todo mês, com a posição dos fundos.',
            'etapas': [
                {'titulo': 'Criar um item novo, se faltar',
                 'texto': 'Só a descrição é informada. O código é gerado pelo banco.',
                 'funcao': 'novo_item',
                 'grava': [('PAR_TB030_ITENS_ATIVOS_FI', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Lançar os valores',
                 'texto': 'Escolhe mês, fundo, ativo e item e informa o valor. A tela soma por ativo e por fundo.',
                 'funcao': 'incluir',
                 'le': ['PAR_TB028_FUNDOS_INVESTIMENTOS', 'PAR_TB029_ATIVOS_FI', 'PAR_TB030_ITENS_ATIVOS_FI',
                        'FIN_TB032_COMPOSICAO_FUNDOS_INVESTIMENTOS'],
                 'grava': [('FIN_TB032_COMPOSICAO_FUNDOS_INVESTIMENTOS', 'grava'),
                           ('FIN_TB032_COMPOSICAO_FUNDOS_INVESTIMENTOS', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'auditoria', 'nome': 'Auditar e liberar', 'icone': 'fa-clipboard-check',
            'quando': 'Antes de gerar o relatório. A liberação vale só para a sessão de quem rodou o teste. Admin e moderador '
                      'entram sem ela.',
            'etapas': [
                {'titulo': 'Conferir as atualizações',
                 'texto': 'Todos os dados precisam estar no mesmo mês do Boletim.',
                 'funcao': '_status_atualizacoes',
                 'le': ['FIN_VW032_RELATORIO_GESTAO_AUDITORIA_ATUALIZACOES', 'FIN_TB020_BOLETIM_FINANCEIRO']},
                {'titulo': 'Conferir o saldo das contas',
                 'texto': 'Compara a linha 61 do Boletim com a soma dos saldos importados. Este teste só informa, não libera nem '
                          'bloqueia.',
                 'funcao': 'teste_conferencia_saldo',
                 'le': ['FIN_TB020_BOLETIM_FINANCEIRO', 'FIN_TB021_SALDO_CONTAS_BF']},
                {'titulo': 'Teste Siscor x Boletim',
                 'texto': 'Compara as linhas 2 e 21 do Boletim com o SISCOR no mês mais recente. Sem diferença e com tudo '
                          'atualizado, o relatório é liberado.',
                 'funcao': 'teste_siscor_boletim',
                 'le': ['FIN_TB020_BOLETIM_FINANCEIRO', 'COR_TB001_EXECUCAO_ORCAMENTARIA_SISCOR']},
                {'titulo': 'Resolver os itens sem vínculo',
                 'texto': 'Lista os itens do SISCOR sem linha no Boletim e grava a linha escolhida.',
                 'funcao': 'vinculo_salvar',
                 'le': ['COR_TB001_EXECUCAO_ORCAMENTARIA_SISCOR', 'FIN_TB019_ESTRUTURA_BOLETIM',
                        'FIN_TB018_VINCULO_ITEM_BOLETIM_FINANCEIRO'],
                 'grava': [('FIN_TB018_VINCULO_ITEM_BOLETIM_FINANCEIRO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')]},
            ],
        },
        {
            'id': 'relatorio', 'nome': 'Gerar o Relatório de Gestão', 'icone': 'fa-file-alt',
            'quando': 'Depois da liberação. São 11 páginas na tela e uma versão completa para PDF.',
            'etapas': [
                {'titulo': 'Sumário Executivo',
                 'texto': 'Texto, gráficos e quadro dos fundos. É a única página em que dá para escrever: as considerações do mês.',
                 'funcao': 'sumario_executivo',
                 'le': ['FIN_TB023_RG_SUMARIO', 'FIN_VW013_GRAFICO_INGRESSOS_SUMARIO_RG',
                        'FIN_VW014_GRAFICO_SAIDAS_SUMARIO_RG', 'FIN_VW030_QUADRO_COMPARATIVO_SUMARIO',
                        'FIN_TB033_OBS_SUMARIO'],
                 'grava': [('FIN_TB033_OBS_SUMARIO', 'grava'), ('FIN_TB033_OBS_SUMARIO', 'atualiza'),
                           ('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Resultado Financeiro e Considerações',
                 'texto': 'A tabela do resultado por natureza e os textos com os gráficos de ingressos e desembolsos.',
                 'funcao': 'consideracoes',
                 'le': ['FIN_VW031_RELATORIO_GESTAO_RESULTADO_FINANCEIRO', 'FIN_TB025_RELATORIO_GESTAO_CONSIDERACOES',
                        'FIN_VW015_GRAFICO_INGRESSOS_CONSIDERACOES_RG', 'FIN_VW016_GRAFICO_SAIDAS_CONSIDERACOES_RG']},
                {'titulo': 'Disponibilidades',
                 'texto': 'Saldos por conta e o texto dos bloqueios judiciais.',
                 'funcao': 'disponibilidades',
                 'le': ['FIN_VW023_DISPONIBILIDADES_CONTAS_EMGEA', 'FIN_VW025_DISPONIBILIDADES_BLOQUEIOS_JUDICIAIS_TEXTO']},
                {'titulo': 'Fundos e títulos',
                 'texto': 'Rentabilidade e composição dos três fundos e a posição dos títulos CVS.',
                 'funcao': 'titulos_consolidados_bb',
                 'le': ['FIN_TB031_QUADROS_RETABILIDADE', 'FIN_VW027_COMPOSICAO_FI', 'FIN_VW026_TITULOS_CUSTODIADOS_RG']},
                {'titulo': 'Relatório completo em PDF',
                 'texto': 'Junta todas as páginas. O texto do Sumário vem de uma tabela diferente da usada na tela.',
                 'funcao': '_contexto_relatorio_completo',
                 'le': ['FIN_TB023_RELATORIO_GESTAO_SUMARIO', 'FIN_TB023_RG_SUMARIO', 'FIN_TB033_OBS_SUMARIO',
                        'FIN_VW031_RELATORIO_GESTAO_RESULTADO_FINANCEIRO', 'FIN_TB025_RELATORIO_GESTAO_CONSIDERACOES']},
            ],
        },
    ],
}
