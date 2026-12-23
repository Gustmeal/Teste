# -*- coding: utf-8 -*-
"""
Documentação das tabelas da Assessoria de Cobranças (credenciamento).

Só fica aqui o que o banco não sabe contar: para que serve cada tabela, quem
grava, quando grava e a ordem do processo. Colunas, tipos, chaves, quantidade
de linhas e datas são lidos ao vivo do SQL Server (ver motor.py).

Se uma tabela nova entrar no código do aplicativo e não for explicada aqui, a
própria tela avisa (conferência com o código).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'credenciamento',
    'nome': 'Assessoria de Cobranças',
    'icone': 'fa-handshake',
    'endpoint_voltar': 'credenciamento.index',
    'tema': 'roxo',
    'resumo': (
        'Do cadastro do edital até o arquivo que informa qual empresa cobra cada contrato, e as metas '
        'de arrecadação de cada empresa. Aqui estão todas as tabelas que o aplicativo lê, grava ou cria '
        'no meio do caminho.'
    ),

    # Arquivos Python varridos na conferência automática
    'arquivos': [
        'app/routes/credenciamento_routes.py',
        'app/routes/edital_routes.py',
        'app/routes/periodo_routes.py',
        'app/routes/empresa_routes.py',
        'app/routes/criterio_routes.py',
        'app/routes/limite_routes.py',
        'app/routes/meta_routes.py',
        'app/utils/distribuir_contratos.py',
        'app/utils/redistribuir_contratos.py',
        'app/utils/distribuicao_inicial.py',
        'app/utils/redistribuicao_dinamica.py',
        'app/utils/visualizador_redistribuicao.py',
        'app/utils/meta_calculator.py',
        'app/utils/audit.py',
    ],

    # =================================================================
    # TABELAS
    # =================================================================
    'tabelas': [
        # ---------------- Entrada de dados ----------------
        {
            'nome': 'COM_TB001_CONTRATO', 'categoria': 'ENTRADA', 'titulo': 'Cadastro dos contratos',
            'guarda': 'Um registro por contrato, com o número do contrato, o CPF/CNPJ do devedor e o produto.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Já precisa estar carregada antes da análise de limites e da distribuição.',
            'uso': 'É daqui que sai o CPF/CNPJ de cada contrato, base da regra de arrasto (todos os contratos '
                   'do mesmo CPF ficam com a mesma empresa).',
        },
        {
            'nome': 'COM_TB007_SITUACAO_CONTRATOS', 'categoria': 'ENTRADA', 'titulo': 'Situação e saldo dos contratos',
            'guarda': 'Situação do crédito, saldo devedor e dias de atraso de cada contrato.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Já precisa estar carregada antes da análise de limites e da distribuição.',
            'uso': 'Filtra os contratos ativos (fkSituacaoCredito = 1), fornece o saldo devedor gravado na '
                   'distribuição, a data de apuração dos limites e o saldo por empresa usado nas metas.',
        },
        {
            'nome': 'COM_TB011_EMPRESA_COBRANCA_ATUAL', 'categoria': 'ENTRADA', 'titulo': 'Empresa que cobra hoje',
            'guarda': 'A empresa de cobrança em que cada contrato está neste momento.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Já precisa estar carregada antes da distribuição, da redistribuição e das metas.',
            'uso': 'Ponto de partida da seleção de contratos. Também mostra se um acordo está em empresa que '
                   'permanece ou em empresa descredenciada.',
        },
        {
            'nome': 'COM_TB012_EMPRESA_COBRANCA_ANTERIORES', 'categoria': 'ENTRADA', 'titulo': 'Empresas que já cobraram',
            'guarda': 'Histórico de empresa por contrato, com a data de fim de cada passagem.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Consultada só quando a opção de distribuição igualitária é marcada na tela.',
            'uso': 'Localiza os contratos que estavam com a empresa descredenciada na data de fim do período anterior.',
        },
        {
            'nome': 'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES', 'categoria': 'ENTRADA', 'titulo': 'Acordos dos contratos',
            'guarda': 'Acordos de cada contrato e o estado deles.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Já precisa estar carregada antes da distribuição.',
            'uso': 'Separa os contratos com acordo vigente (fkEstadoAcordo = 1), que têm prioridade na distribuição.',
        },
        {
            'nome': 'COM_TB013_SUSPENSO_DECISAO_JUDICIAL', 'categoria': 'ENTRADA', 'titulo': 'Contratos suspensos pela Justiça',
            'guarda': 'Contratos com a cobrança suspensa por decisão judicial.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Consultada na redistribuição.',
            'uso': 'Contratos que estão aqui ficam fora da redistribuição.',
        },
        {
            'nome': 'COM_TB016_PROCESSOS_JUDICIAIS', 'categoria': 'ENTRADA', 'titulo': 'Processos judiciais',
            'guarda': 'Processos judiciais ligados aos contratos.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Consultada no início da distribuição.',
            'uso': 'Se o CPF tem qualquer contrato com processo, todos os contratos dele ficam com as assessorias '
                   'e nenhum vai para a SERASA.',
        },
        {
            'nome': 'COM_TB062_REMUNERACAO_ESTIMADA', 'categoria': 'ENTRADA', 'titulo': 'Arrecadação por empresa',
            'guarda': 'Valores arrecadados por empresa de cobrança, por data.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Já precisa ter o período anterior carregado antes da análise de limites.',
            'uso': 'A participação de cada empresa na arrecadação define o percentual de contratos que ela recebe.',
        },
        {
            'nome': 'COM_TB082_DISTRIBUICAO_SERASA_ASSESSORIA_CRITERIOS', 'categoria': 'ENTRADA',
            'titulo': 'Triagem SERASA x assessorias',
            'guarda': 'Para cada contrato, o destino previsto (coluna ONDE: SERASA ou ASSESSORIA) e as marcações '
                      'de situação especial e de judicialização.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Precisa estar preenchida antes de distribuir. Se estiver vazia, a distribuição é encerrada.',
            'uso': 'É a porta de entrada da seleção: separa o que vai para a SERASA do que é rateado entre as '
                   'assessorias. Contratos com SIT_ESPECIAL preenchido ficam fora dessa seleção.',
        },
        {
            'nome': 'DCA_TB012_METAS', 'categoria': 'ENTRADA', 'titulo': 'Meta mensal do SISCOR',
            'guarda': 'Valor mensal da meta por edital, período e competência, com os dias úteis do mês.',
            'origem': 'Carga externa. Nenhuma tela do aplicativo grava aqui.',
            'quando': 'Precisa estar carregada antes de calcular a distribuição de metas.',
            'uso': 'É o valor total que será dividido entre as empresas. Vale sempre a DT_REFERENCIA mais recente.',
        },
        {
            'nome': 'DCA_TB013_METAS_PERIODO_AVALIATIVO', 'categoria': 'ENTRADA', 'titulo': 'Meta global do período',
            'guarda': 'Meta total do período, dias úteis, índice de incremento e valor por dia útil.',
            'origem': 'Carga externa. Nenhuma tela do aplicativo grava aqui.',
            'quando': 'Consultada ao abrir a visualização do cálculo de redistribuição.',
            'uso': 'Serve de base para demonstrar o cálculo na tela Visualizar Redistribuição.',
        },
        {
            'nome': 'DCA_TB014_METAS_PERCENTUAIS_DISTRIBUICAO', 'categoria': 'ENTRADA', 'titulo': 'Percentual de saldo por empresa',
            'guarda': 'Saldo devedor distribuído e percentual de cada empresa em cada data de referência.',
            'origem': 'Carga externa. Nenhuma tela do aplicativo grava aqui.',
            'quando': 'Consultada ao abrir a visualização do cálculo de redistribuição.',
            'uso': 'Mostra como os percentuais mudaram a cada saída de empresa.',
        },
        {
            'nome': 'DCA_TB021_PERCENTUAL_TERMO', 'categoria': 'ENTRADA', 'titulo': 'Percentuais do Meta Termo',
            'guarda': 'Saldo devedor, percentual e meta percentual de cada empresa por edital e período.',
            'origem': 'Carga externa. Nenhuma tela do aplicativo grava aqui.',
            'quando': 'Consultada ao abrir ou exportar o Meta Termo.',
            'uso': 'A tela mostra sempre o edital e o período mais recentes desta tabela.',
        },
        {
            'nome': 'COR_TB002_REPROGRAMACAO_ORCAMENTARIA_SISCOR', 'categoria': 'ENTRADA', 'titulo': 'Orçamento do SISCOR',
            'guarda': 'Previsão orçamentária por mês, unidade, natureza e fase.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Consultada no cálculo automático de metas.',
            'uso': 'O cálculo soma a previsão da SUPEC (natureza 3) na fase mais recente do orçamento.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'DCA_TB008_EDITAIS', 'categoria': 'CADASTRO', 'titulo': 'Editais',
            'guarda': 'Número, ano e descrição de cada edital de credenciamento.',
            'origem': 'Digitado na tela Editais.',
            'quando': 'Gravada ao cadastrar, editar ou excluir um edital. A exclusão só preenche DELETED_AT.',
            'uso': 'Tudo no aplicativo é amarrado a um edital. A distribuição usa sempre o último cadastrado.',
        },
        {
            'nome': 'DCA_TB001_PERIODO_AVALIACAO', 'categoria': 'CADASTRO', 'titulo': 'Períodos de avaliação',
            'guarda': 'Períodos de cada edital, com data de início e de fim.',
            'origem': 'Digitado na tela Períodos.',
            'quando': 'Gravada ao cadastrar, editar ou excluir um período. A exclusão só preenche DELETED_AT.',
            'uso': 'Define a janela de datas usada para somar a arrecadação e os meses das metas.',
            'obs': 'Tem dois identificadores: ID é a chave da tabela e ID_PERIODO é o número do período. '
                   'A distribuição e as metas gravam o ID_PERIODO.',
        },
        {
            'nome': 'DCA_TB002_EMPRESAS_PARTICIPANTES', 'categoria': 'CADASTRO', 'titulo': 'Empresas participantes',
            'guarda': 'Empresas de cada período e a condição delas: NOVA, PERMANECE, DESCREDENCIADA ou '
                      'DESCREDENCIADA NO PERÍODO.',
            'origem': 'Digitado na tela Empresas do período, escolhendo da lista de empresas de cobrança.',
            'quando': 'Gravada ao incluir, editar ou excluir uma empresa do período.',
            'uso': 'A condição decide quem recebe contratos, quem mantém os acordos e de quem os contratos saem.',
            'obs': 'A SERASA (223371) não deve ser cadastrada aqui, porque não entra no rateio.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'DCA_TB003_LIMITES_DISTRIBUICAO', 'categoria': 'PARAMETRO', 'titulo': 'Limites de distribuição',
            'guarda': 'Percentual, quantidade e valor máximo de contratos por empresa, edital, período e critério.',
            'origem': 'Calculado pela Análise de Limites, ajustado na tela de limites e refeito na redistribuição.',
            'quando': 'Gravada ao salvar a análise. Quantidade e valor são atualizados no fim da distribuição.',
            'uso': 'O PERCENTUAL_FINAL diz quantos CPFs cada empresa recebe no rateio.',
        },
        {
            'nome': 'DCA_TB004_CRITERIO_SELECAO', 'categoria': 'PARAMETRO', 'titulo': 'Critérios de seleção',
            'guarda': 'Código e descrição do motivo pelo qual um contrato foi para uma empresa.',
            'origem': 'Digitado na tela Critérios de Distribuição ou criado na tela de redistribuição.',
            'quando': 'Precisa estar preenchida antes de distribuir.',
            'uso': 'Carimba cada contrato distribuído: 1 acordo em empresa que permanece, 3 empresa descredenciada, '
                   '4 demais contratos, 6 arrasto e 13 SERASA. Os limites da análise usam o 7.',
        },
        {
            'nome': 'PAR_TB002_EMPRESA_RESPONSAVEL_COBRANCA', 'categoria': 'PARAMETRO', 'titulo': 'Lista de empresas de cobrança',
            'guarda': 'Código, nome e nome abreviado de todas as empresas de cobrança.',
            'origem': 'Tabela corporativa. O portal só lê.',
            'quando': 'Consultada ao incluir empresa no período e nos relatórios.',
            'uso': 'Preenche a lista de escolha de empresas e traduz o código para o nome, inclusive da SERASA.',
        },
        {
            'nome': 'PAR_TB001_PRODUTOS', 'categoria': 'PARAMETRO', 'titulo': 'Produtos',
            'guarda': 'Código e nome abreviado dos produtos dos contratos.',
            'origem': 'Tabela corporativa. O portal só lê.',
            'quando': 'Consultada nos relatórios e no dashboard.',
            'uso': 'Traduz o código do produto para o nome.',
        },
        {
            'nome': 'AUX_TB004_CALENDARIO', 'categoria': 'PARAMETRO', 'titulo': 'Calendário de dias úteis',
            'guarda': 'Uma linha por data, indicando se é dia útil.',
            'origem': 'Tabela auxiliar. O portal só lê.',
            'quando': 'Consultada nos cálculos de metas que dependem de dias úteis.',
            'uso': 'Conta os dias úteis para dividir a meta do mês quando uma empresa sai no meio dele.',
        },

        # ---------------- Transição ----------------
        {
            'nome': 'DCA_TB006_DISTRIBUIVEIS', 'categoria': 'TRANSICAO', 'titulo': 'Fila de contratos a distribuir',
            'guarda': 'Contratos que ainda esperam uma empresa, com CPF e saldo devedor.',
            'origem': 'Montada pelo próprio processo, a partir das tabelas de entrada.',
            'quando': 'É esvaziada (TRUNCATE) e montada de novo no começo de cada análise, distribuição e redistribuição.',
            'uso': 'Cada etapa pega contratos daqui, grava na DCA_TB005 e apaga da fila. No fim, o que sobrar não foi '
                   'distribuído.',
            'obs': 'A tabela é fixa no banco, mas o conteúdo é passageiro e não separa edital nem período. '
                   'Não serve como histórico.',
        },
        {
            'nome': 'DCA_TB007_ARRASTAVEIS', 'categoria': 'TRANSICAO', 'titulo': 'Contratos do mesmo CPF',
            'guarda': 'Contratos de CPFs que têm mais de um contrato na fila.',
            'origem': 'Montada na redistribuição, a partir da DCA_TB006.',
            'quando': 'É esvaziada no começo de cada processo, mas só a redistribuição coloca dados nela.',
            'uso': 'Garante que todos os contratos do mesmo CPF vão juntos para a mesma empresa.',
            'obs': 'Na distribuição normal o arrasto é feito com tabelas temporárias, então esta fica vazia.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'DCA_TB005_DISTRIBUICAO', 'categoria': 'RESULTADO', 'titulo': 'Distribuição dos contratos',
            'guarda': 'O resultado final: qual empresa cobra cada contrato, por qual critério e com qual saldo.',
            'origem': 'Gravada por todas as etapas da distribuição e da redistribuição.',
            'quando': 'A distribuição completa apaga o que havia do mesmo edital e período antes de gravar de novo.',
            'uso': 'Alimenta o arquivo TXT de homologação, os relatórios em Excel e PDF, o dashboard e as metas.',
        },
        {
            'nome': 'DCA_TB017_DISTRIBUICAO_SUMARIO', 'categoria': 'RESULTADO', 'titulo': 'Resumo das metas por empresa',
            'guarda': 'Uma linha por empresa, com o saldo devedor e o percentual dela.',
            'origem': 'Gravada ao salvar a distribuição ou a redistribuição de metas.',
            'quando': 'A distribuição inicial marca os registros antigos como excluídos. A redistribuição acrescenta '
                      'novos registros com a data do descredenciamento.',
            'uso': 'É o cabeçalho da DCA_TB019 e fornece o nome da empresa para a lista de metas e o Meta Termo.',
        },
        {
            'nome': 'DCA_TB019_DISTRIBUICAO_MENSAL', 'categoria': 'RESULTADO', 'titulo': 'Meta mensal por empresa',
            'guarda': 'O valor da meta de cada empresa em cada mês.',
            'origem': 'Gravada junto com a DCA_TB017, ligada pelo ID_DISTRIBUICAO_SUMARIO.',
            'quando': 'Ao salvar a distribuição ou a redistribuição de metas.',
            'uso': 'É a tabela que a tela Metas de Avaliação lista e exporta.',
        },
        {
            'nome': 'DCA_TB018_METAS_REDISTRIBUIDAS_MENSAL', 'categoria': 'RESULTADO', 'titulo': 'Histórico das metas',
            'guarda': 'Resumo e meta mensal na mesma linha, por data de referência.',
            'origem': 'Gravada junto com a DCA_TB017 e a DCA_TB019.',
            'quando': 'Ao salvar a distribuição ou a redistribuição de metas.',
            'uso': 'A redistribuição parte sempre da última DT_REFERENCIA gravada aqui.',
        },
        {
            'nome': 'DCA_TB009_META_AVALIACAO', 'categoria': 'RESULTADO', 'titulo': 'Metas do cálculo automático',
            'guarda': 'Metas mensais de arrecadação, acionamento, liquidação e bonificação por empresa.',
            'origem': 'Cálculo automático de metas, rota anterior às tabelas DCA_TB017 a DCA_TB019.',
            'quando': 'Ao salvar o cálculo automático.',
            'uso': 'A contagem de metas da página inicial do aplicativo ainda sai daqui.',
            'obs': 'A tela Metas de Avaliação não usa esta tabela. Ela lista a DCA_TB019.',
        },
        {
            'nome': 'DCA_TB010_META_SEMESTRAL', 'categoria': 'RESULTADO', 'titulo': 'Meta total do cálculo automático',
            'guarda': 'Saldo devedor, percentual e meta total por empresa no período.',
            'origem': 'Cálculo automático de metas, junto com a DCA_TB009.',
            'quando': 'Ao salvar o cálculo automático.',
            'uso': 'Guarda o total de cada empresa. Nenhuma outra tela do aplicativo consulta esta tabela.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada cadastro, edição, exclusão, distribuição e homologação.',
            'uso': 'Consulta em Logs de Auditoria. A homologação da distribuição fica registrada só aqui.',
        },
        {
            'nome': 'APK_TB002_USUARIOS', 'categoria': 'APOIO', 'titulo': 'Usuários do portal',
            'guarda': 'Usuários e perfis de acesso.',
            'origem': 'Gerenciar Usuários.',
            'quando': 'Consultada ao abrir a página inicial do aplicativo.',
            'uso': 'Conta os usuários ativos quando quem abre a página é administrador.',
        },
        {
            'nome': 'DCA_TB001_EDITAIS', 'categoria': 'APOIO', 'titulo': 'Editais na busca de contrato',
            'guarda': 'Nome citado só na busca de contrato do dashboard, para mostrar o número e o ano do edital.',
            'origem': 'Não há tela que grave nesta tabela.',
            'quando': 'Consultada ao buscar um contrato no dashboard.',
            'uso': 'Mostra o número e o ano do edital do contrato buscado.',
            'obs': 'Todo o resto do aplicativo usa a DCA_TB008_EDITAIS. Se aqui aparecer "não localizada", a busca '
                   'de contrato do dashboard precisa ser corrigida para a DCA_TB008.',
        },
    ],

    # =================================================================
    # TEMPORÁRIAS (só existem enquanto a etapa roda)
    # =================================================================
    'temporarias': [
        {
            'nome': '#CPFsSerasa', 'titulo': 'CPFs marcados para a SERASA',
            'guarda': 'CPFs que têm contrato com ONDE = SERASA na COM_TB082.',
            'quando': 'No começo da seleção de contratos e da etapa da SERASA.',
            'uso': 'Tira esses CPFs do rateio das assessorias e define quem vai para a SERASA.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor')],
        },
        {
            'nome': '#CPFsJudicializados', 'titulo': 'CPFs com processo judicial',
            'guarda': 'CPFs com pelo menos um contrato ativo que tem processo na COM_TB016.',
            'quando': 'Na seleção dos contratos distribuíveis e na etapa da SERASA.',
            'uso': 'Leva o CPF inteiro para as assessorias e impede que parte dele vá para a SERASA.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor')],
        },
        {
            'nome': '#CPFsComAcordo', 'titulo': 'CPFs com acordo em empresa que permanece',
            'guarda': 'CPFs com acordo vigente em empresa de condição PERMANECE.',
            'quando': 'Na seleção de contratos, depois da primeira carga da fila.',
            'uso': 'Traz para a fila todos os contratos desses CPFs que ainda não estavam lá.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor')],
        },
        {
            'nome': '#CPFsAcordoPermanece', 'titulo': 'CPFs protegidos pelo acordo',
            'guarda': 'CPFs com acordo vigente em empresa que permanece, usados como exceção.',
            'quando': 'Na contagem e na distribuição da SERASA.',
            'uso': 'Impede que esses CPFs vão para a SERASA, porque o acordo prevalece.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor')],
        },
        {
            'nome': '#CPFsParaDistribuir', 'titulo': 'CPFs que saem da empresa descredenciada',
            'guarda': 'CPFs a repassar, numerados em ordem aleatória.',
            'quando': 'Na etapa de empresas descredenciadas, nos dois modos.',
            'uso': 'A numeração aleatória é o que faz o repasse ser equilibrado.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor'), ('CpfRowNumber', 'Posição sorteada do CPF')],
        },
        {
            'nome': '#EmpresasReceptoras', 'titulo': 'Empresas que vão receber',
            'guarda': 'Empresas aptas a receber os CPFs da descredenciada, numeradas.',
            'quando': 'Na etapa de empresas descredenciadas, nos dois modos.',
            'uso': 'Forma a roda em que os CPFs são entregues, um para cada empresa por vez.',
            'colunas': [('ID_EMPRESA', 'Código da empresa'), ('EmpresaRowNumber', 'Posição da empresa na roda')],
        },
        {
            'nome': '#CpfEmpresaMap', 'titulo': 'De qual CPF para qual empresa',
            'guarda': 'O par CPF e empresa definido no repasse.',
            'quando': 'Na etapa de empresas descredenciadas, depois das duas anteriores.',
            'uso': 'Grava na DCA_TB005 todos os contratos do CPF na mesma empresa e apaga o CPF da fila.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor'), ('ID_EMPRESA', 'Empresa que recebe')],
        },
        {
            'nome': '#CPFsParaArrasto', 'titulo': 'CPFs com mais de um contrato',
            'guarda': 'CPFs com dois ou mais contratos na fila e nenhum distribuído, em ordem aleatória.',
            'quando': 'Na etapa de arrasto sem acordo.',
            'uso': 'Define quais CPFs serão distribuídos por inteiro nesta etapa.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor'), ('CpfRowNumber', 'Posição sorteada do CPF')],
        },
        {
            'nome': '#EmpresasInfo', 'titulo': 'Cota de cada empresa',
            'guarda': 'Quantos CPFs cada empresa deve receber, calculado pelo PERCENTUAL_FINAL da DCA_TB003.',
            'quando': 'No arrasto sem acordo e nos demais contratos. Cada etapa cria a sua.',
            'uso': 'Arredonda as cotas para baixo e entrega as sobras às maiores frações.',
            'colunas': [('ID_EMPRESA', 'Código da empresa'), ('percentual', 'Percentual da empresa'),
                        ('parte_fracionaria', 'Fração usada para distribuir as sobras'),
                        ('total_a_receber', 'Cota final no arrasto'),
                        ('cpfs_atuais', 'CPFs que a empresa já tem (só nos demais contratos)'),
                        ('total_cpfs_a_receber', 'Cota final nos demais contratos')],
        },
        {
            'nome': '#FaixasDeAtribuicao', 'titulo': 'Faixas de atribuição',
            'guarda': 'O intervalo de posições de CPF que pertence a cada empresa.',
            'quando': 'Na etapa de arrasto sem acordo, depois da cota.',
            'uso': 'Transforma a cota em começo e fim de faixa para o cruzamento com os CPFs.',
            'colunas': [('ID_EMPRESA', 'Código da empresa'), ('total_a_receber', 'Cota da empresa'),
                        ('inicio_faixa', 'Primeira posição'), ('fim_faixa', 'Última posição')],
        },
        {
            'nome': '#ArrastoMapping', 'titulo': 'Resultado do arrasto',
            'guarda': 'O par CPF e empresa definido no arrasto.',
            'quando': 'Na etapa de arrasto sem acordo, por último.',
            'uso': 'Grava os contratos na DCA_TB005 e apaga os CPFs da fila.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor'), ('ID_EMPRESA', 'Empresa que recebe')],
        },
        {
            'nome': '#CPFsRestantes', 'titulo': 'CPFs que sobraram na fila',
            'guarda': 'CPFs ainda sem empresa, com quantidade de contratos e valor, em ordem aleatória.',
            'quando': 'Na etapa dos demais contratos.',
            'uso': 'É o que falta distribuir depois de acordos, SERASA e arrasto.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor'), ('qtd_contratos', 'Contratos do CPF'),
                        ('valor_total', 'Saldo devedor do CPF'), ('ordem_cpf', 'Posição sorteada do CPF')],
        },
        {
            'nome': '#AtribuicaoCPF', 'titulo': 'Resultado dos demais contratos',
            'guarda': 'O par CPF e empresa definido na última etapa.',
            'quando': 'Na etapa dos demais contratos, por último.',
            'uso': 'Grava os contratos na DCA_TB005 e apaga os CPFs da fila.',
            'colunas': [('NR_CPF_CNPJ', 'CPF ou CNPJ do devedor'), ('ID_EMPRESA', 'Empresa que recebe')],
        },
        {
            'nome': '##ResultadoDemaisContratos', 'titulo': 'Contador da última etapa',
            'guarda': 'Só a quantidade de contratos distribuídos nos demais contratos.',
            'quando': 'No fim da etapa dos demais contratos. É apagada logo depois de o portal ler o número.',
            'uso': 'Devolve a quantidade para a tela de resultado.',
            'colunas': [('contratos_distribuidos', 'Quantidade de contratos')],
            'obs': 'Tem dois # porque é global: fica visível para outras conexões enquanto existe.',
        },
    ],

    # =================================================================
    # FLUXO (na ordem em que o trabalho acontece)
    # =================================================================
    'processos': [
        {
            'id': 'preparo', 'nome': 'Preparar o período', 'icone': 'fa-clipboard-list',
            'quando': 'No começo de cada edital ou período. Tudo aqui é digitado nas telas.',
            'etapas': [
                {'titulo': 'Cadastrar o edital', 'texto': 'Número, ano e descrição.',
                 'grava': [('DCA_TB008_EDITAIS', 'grava')]},
                {'titulo': 'Cadastrar o período', 'texto': 'Datas de início e fim, ligadas ao edital.',
                 'le': ['DCA_TB008_EDITAIS'], 'grava': [('DCA_TB001_PERIODO_AVALIACAO', 'grava')]},
                {'titulo': 'Incluir as empresas e a condição de cada uma',
                 'texto': 'A empresa é escolhida da lista corporativa e recebe a condição NOVA, PERMANECE ou '
                          'DESCREDENCIADA.',
                 'le': ['PAR_TB002_EMPRESA_RESPONSAVEL_COBRANCA', 'DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB008_EDITAIS'],
                 'grava': [('DCA_TB002_EMPRESAS_PARTICIPANTES', 'grava')]},
                {'titulo': 'Conferir os critérios', 'texto': 'Os códigos 1, 3, 4, 6 e 13 precisam existir para a '
                                                             'distribuição gravar.',
                 'grava': [('DCA_TB004_CRITERIO_SELECAO', 'grava')]},
            ],
        },
        {
            'id': 'limites', 'nome': 'Analisar os limites', 'icone': 'fa-balance-scale',
            'quando': 'Depois do cadastro e antes de distribuir. Botão de análise em Processos Referentes Distribuição.',
            'etapas': [
                {'titulo': 'Contar os contratos das assessorias',
                 'texto': 'A fila é esvaziada e montada para saber quantos contratos serão rateados.',
                 'funcao': 'selecionar_contratos',
                 'le': ['DCA_TB008_EDITAIS', 'DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB002_EMPRESAS_PARTICIPANTES',
                        'COM_TB082_DISTRIBUICAO_SERASA_ASSESSORIA_CRITERIOS', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'COM_TB001_CONTRATO', 'COM_TB007_SITUACAO_CONTRATOS', 'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES'],
                 'temp': ['#CPFsSerasa', '#CPFsComAcordo'],
                 'grava': [('DCA_TB006_DISTRIBUIVEIS', 'esvazia'), ('DCA_TB007_ARRASTAVEIS', 'esvazia'),
                           ('DCA_TB006_DISTRIBUIVEIS', 'grava')]},
                {'titulo': 'Calcular o percentual de cada empresa',
                 'texto': 'Empresas que permanecem usam a arrecadação do período anterior. Se todas são novas, o '
                          'percentual é dividido entre elas.',
                 'funcao': 'analise_limites',
                 'le': ['COM_TB062_REMUNERACAO_ESTIMADA', 'DCA_TB002_EMPRESAS_PARTICIPANTES',
                        'DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB008_EDITAIS']},
                {'titulo': 'Contar a parte da SERASA',
                 'texto': 'Número só informativo. A SERASA não entra nos 100% das assessorias.',
                 'funcao': 'contar_contratos_serasa',
                 'le': ['COM_TB082_DISTRIBUICAO_SERASA_ASSESSORIA_CRITERIOS', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'COM_TB001_CONTRATO', 'COM_TB007_SITUACAO_CONTRATOS', 'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES',
                        'DCA_TB002_EMPRESAS_PARTICIPANTES'],
                 'temp': ['#CPFsSerasa', '#CPFsAcordoPermanece']},
                {'titulo': 'Salvar os limites',
                 'texto': 'Os limites anteriores do critério 7 são apagados e os novos entram somando 100%.',
                 'funcao': 'salvar_limites',
                 'le': ['COM_TB007_SITUACAO_CONTRATOS'],
                 'grava': [('DCA_TB003_LIMITES_DISTRIBUICAO', 'apaga'), ('DCA_TB003_LIMITES_DISTRIBUICAO', 'grava')]},
            ],
        },
        {
            'id': 'distribuicao', 'nome': 'Distribuir os contratos', 'icone': 'fa-random',
            'quando': 'Ao executar o processo completo na tela Distribuir Contratos. As etapas rodam nesta ordem.',
            'etapas': [
                {'titulo': 'Montar a fila',
                 'texto': 'Esvazia a fila e coloca nela os CPFs com processo judicial, os contratos de assessoria e '
                          'os CPFs com acordo em empresa que permanece.',
                 'funcao': 'selecionar_contratos_distribuiveis',
                 'le': ['DCA_TB008_EDITAIS', 'DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB002_EMPRESAS_PARTICIPANTES',
                        'COM_TB082_DISTRIBUICAO_SERASA_ASSESSORIA_CRITERIOS', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'COM_TB001_CONTRATO', 'COM_TB007_SITUACAO_CONTRATOS', 'COM_TB016_PROCESSOS_JUDICIAIS',
                        'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES'],
                 'temp': ['#CPFsSerasa', '#CPFsJudicializados', '#CPFsComAcordo'],
                 'grava': [('DCA_TB006_DISTRIBUIVEIS', 'esvazia'), ('DCA_TB007_ARRASTAVEIS', 'esvazia'),
                           ('DCA_TB006_DISTRIBUIVEIS', 'grava')]},
                {'titulo': 'Acordos em empresa que permanece',
                 'texto': 'Apaga a distribuição anterior do mesmo edital e período. Depois mantém o contrato com '
                          'acordo na empresa em que ele já está. Critério 1.',
                 'funcao': 'distribuir_acordos_vigentes_empresas_permanece',
                 'le': ['DCA_TB006_DISTRIBUIVEIS', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES', 'DCA_TB002_EMPRESAS_PARTICIPANTES'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'apaga'), ('DCA_TB005_DISTRIBUICAO', 'grava'),
                           ('DCA_TB006_DISTRIBUIVEIS', 'apaga')]},
                {'titulo': 'SERASA',
                 'texto': 'Grava direto no resultado, sem passar pela fila. CPF com processo ou com acordo em empresa '
                          'que permanece não entra. Critério 13.',
                 'funcao': 'distribuir_contratos_serasa',
                 'le': ['COM_TB082_DISTRIBUICAO_SERASA_ASSESSORIA_CRITERIOS', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'COM_TB001_CONTRATO', 'COM_TB007_SITUACAO_CONTRATOS', 'COM_TB016_PROCESSOS_JUDICIAIS',
                        'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES', 'DCA_TB002_EMPRESAS_PARTICIPANTES'],
                 'temp': ['#CPFsSerasa', '#CPFsAcordoPermanece', '#CPFsJudicializados'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'grava')]},
                {'titulo': 'Empresas descredenciadas',
                 'texto': 'Repassa os CPFs da empresa que saiu, um para cada empresa por vez. No modo igualitário, os '
                          'CPFs vêm do histórico da empresa escolhida na tela (COM_TB012). Critério 3.',
                 'funcao': 'distribuir_acordos_vigentes_empresas_descredenciadas',
                 'le': ['DCA_TB006_DISTRIBUIVEIS', 'DCA_TB002_EMPRESAS_PARTICIPANTES', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'COM_TB009_ACORDOS_LIQUIDADOS_VIGENTES', 'COM_TB012_EMPRESA_COBRANCA_ANTERIORES'],
                 'temp': ['#CPFsParaDistribuir', '#EmpresasReceptoras', '#CpfEmpresaMap'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'grava'), ('DCA_TB006_DISTRIBUIVEIS', 'apaga')]},
                {'titulo': 'Arrasto com acordo',
                 'texto': 'Se o CPF já foi para uma empresa por causa de um acordo, os outros contratos dele vão junto. '
                          'Critério 6.',
                 'funcao': 'aplicar_regra_arrasto_acordos',
                 'le': ['DCA_TB005_DISTRIBUICAO', 'DCA_TB006_DISTRIBUIVEIS'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'grava'), ('DCA_TB006_DISTRIBUIVEIS', 'apaga')]},
                {'titulo': 'Arrasto sem acordo',
                 'texto': 'CPFs com mais de um contrato são distribuídos inteiros, conforme o percentual de cada '
                          'empresa. Critério 6.',
                 'funcao': 'aplicar_regra_arrasto_sem_acordo',
                 'le': ['DCA_TB006_DISTRIBUIVEIS', 'DCA_TB002_EMPRESAS_PARTICIPANTES', 'DCA_TB003_LIMITES_DISTRIBUICAO'],
                 'temp': ['#CPFsParaArrasto', '#EmpresasInfo', '#FaixasDeAtribuicao', '#ArrastoMapping'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'grava'), ('DCA_TB006_DISTRIBUIVEIS', 'apaga')]},
                {'titulo': 'Demais contratos',
                 'texto': 'Distribui o que sobrou, descontando os CPFs que cada empresa já recebeu, para fechar no '
                          'percentual dela. Critério 4.',
                 'funcao': 'distribuir_demais_contratos',
                 'le': ['DCA_TB006_DISTRIBUIVEIS', 'DCA_TB005_DISTRIBUICAO', 'DCA_TB002_EMPRESAS_PARTICIPANTES',
                        'DCA_TB003_LIMITES_DISTRIBUICAO'],
                 'temp': ['#CPFsRestantes', '#EmpresasInfo', '#AtribuicaoCPF', '##ResultadoDemaisContratos'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'grava'), ('DCA_TB006_DISTRIBUIVEIS', 'apaga')]},
                {'titulo': 'Atualizar os limites',
                 'texto': 'Grava a quantidade e o valor que cada assessoria recebeu. O percentual não muda.',
                 'funcao': 'atualizar_limites_distribuicao',
                 'le': ['DCA_TB005_DISTRIBUICAO'],
                 'grava': [('DCA_TB003_LIMITES_DISTRIBUICAO', 'atualiza')]},
            ],
        },
        {
            'id': 'redistribuicao', 'nome': 'Redistribuir uma empresa que saiu', 'icone': 'fa-people-arrows',
            'quando': 'Quando uma empresa é descredenciada no meio do período. Tela Redistribuir Contratos.',
            'etapas': [
                {'titulo': 'Selecionar os contratos da empresa que sai',
                 'texto': 'Só contratos ativos, com saldo e sem suspensão judicial. Se a empresa não tiver contratos na '
                          'COM_TB011, usa a última distribuição.',
                 'funcao': 'selecionar_contratos_para_redistribuicao',
                 'le': ['COM_TB011_EMPRESA_COBRANCA_ATUAL', 'COM_TB001_CONTRATO', 'COM_TB007_SITUACAO_CONTRATOS',
                        'COM_TB013_SUSPENSO_DECISAO_JUDICIAL', 'DCA_TB005_DISTRIBUICAO'],
                 'grava': [('DCA_TB006_DISTRIBUIVEIS', 'esvazia'), ('DCA_TB007_ARRASTAVEIS', 'esvazia'),
                           ('DCA_TB006_DISTRIBUIVEIS', 'grava')]},
                {'titulo': 'Calcular os novos percentuais',
                 'texto': 'O percentual da empresa que sai é dividido entre as que ficam.',
                 'funcao': 'calcular_percentuais_redistribuicao',
                 'le': ['DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB002_EMPRESAS_PARTICIPANTES',
                        'COM_TB062_REMUNERACAO_ESTIMADA']},
                {'titulo': 'Gravar os novos limites',
                 'texto': 'Refaz os limites do critério escolhido na tela e calcula a quantidade máxima por empresa.',
                 'funcao': 'redistribuir_percentuais',
                 'le': ['DCA_TB006_DISTRIBUIVEIS'],
                 'grava': [('DCA_TB003_LIMITES_DISTRIBUICAO', 'apaga'), ('DCA_TB003_LIMITES_DISTRIBUICAO', 'grava'),
                           ('DCA_TB003_LIMITES_DISTRIBUICAO', 'atualiza')]},
                {'titulo': 'Distribuir os CPFs com mais de um contrato',
                 'texto': 'Passa esses contratos da fila para a tabela de arrastáveis e entrega cada CPF inteiro a uma '
                          'empresa.',
                 'funcao': 'processar_contratos_arrastaveis',
                 'le': ['DCA_TB006_DISTRIBUIVEIS', 'DCA_TB003_LIMITES_DISTRIBUICAO', 'DCA_TB005_DISTRIBUICAO',
                        'COM_TB007_SITUACAO_CONTRATOS'],
                 'grava': [('DCA_TB007_ARRASTAVEIS', 'esvazia'), ('DCA_TB007_ARRASTAVEIS', 'grava'),
                           ('DCA_TB006_DISTRIBUIVEIS', 'apaga'), ('DCA_TB005_DISTRIBUICAO', 'apaga'),
                           ('DCA_TB005_DISTRIBUICAO', 'grava')]},
                {'titulo': 'Distribuir os demais contratos',
                 'texto': 'Entrega os contratos restantes à empresa que está mais longe do próprio limite e esvazia a '
                          'fila.',
                 'funcao': 'processar_demais_contratos',
                 'le': ['DCA_TB006_DISTRIBUIVEIS', 'DCA_TB003_LIMITES_DISTRIBUICAO'],
                 'grava': [('DCA_TB005_DISTRIBUICAO', 'apaga'), ('DCA_TB005_DISTRIBUICAO', 'grava'),
                           ('DCA_TB006_DISTRIBUIVEIS', 'esvazia')]},
            ],
        },
        {
            'id': 'entrega', 'nome': 'Homologar e consultar', 'icone': 'fa-file-export',
            'quando': 'Depois de distribuir ou redistribuir.',
            'etapas': [
                {'titulo': 'Homologar',
                 'texto': 'Registra quem homologou e gera o arquivo TXT com o contrato e a nova empresa.',
                 'funcao': 'homologar_distribuicao',
                 'le': ['DCA_TB005_DISTRIBUICAO', 'DCA_TB008_EDITAIS', 'DCA_TB001_PERIODO_AVALIACAO'],
                 'grava': [('APK_TB001_AUDIT_LOG', 'grava')]},
                {'titulo': 'Relatórios em Excel e PDF',
                 'texto': 'Resumo, planilha por empresa e analítico por CPF. Só leitura.',
                 'funcao': 'gerar_excel_empresas',
                 'le': ['DCA_TB005_DISTRIBUICAO', 'DCA_TB002_EMPRESAS_PARTICIPANTES', 'COM_TB001_CONTRATO',
                        'COM_TB007_SITUACAO_CONTRATOS', 'PAR_TB001_PRODUTOS', 'PAR_TB002_EMPRESA_RESPONSAVEL_COBRANCA',
                        'DCA_TB004_CRITERIO_SELECAO']},
                {'titulo': 'Dashboard e busca de contrato',
                 'texto': 'Totais por empresa, critério e produto. A busca mostra a empresa de um contrato. Só leitura.',
                 'funcao': 'api_dashboard_data',
                 'le': ['DCA_TB005_DISTRIBUICAO', 'PAR_TB002_EMPRESA_RESPONSAVEL_COBRANCA', 'DCA_TB004_CRITERIO_SELECAO',
                        'COM_TB001_CONTRATO', 'PAR_TB001_PRODUTOS', 'COM_TB007_SITUACAO_CONTRATOS',
                        'DCA_TB008_EDITAIS', 'DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB001_EDITAIS']},
            ],
        },
        {
            'id': 'metas', 'nome': 'Distribuir e redistribuir metas', 'icone': 'fa-bullseye',
            'quando': 'No começo do período e a cada saída de empresa. Tela Metas de Avaliação.',
            'etapas': [
                {'titulo': 'Calcular a parte de cada empresa',
                 'texto': 'O saldo devedor atual de cada empresa define o percentual dela sobre a meta mensal do SISCOR.',
                 'funcao': 'calcular_distribuicao',
                 'le': ['COM_TB007_SITUACAO_CONTRATOS', 'COM_TB011_EMPRESA_COBRANCA_ATUAL',
                        'DCA_TB002_EMPRESAS_PARTICIPANTES', 'DCA_TB012_METAS', 'DCA_TB001_PERIODO_AVALIACAO']},
                {'titulo': 'Salvar a distribuição inicial',
                 'texto': 'Marca as metas antigas do edital e período como excluídas e grava as novas nas três tabelas.',
                 'funcao': 'salvar_distribuicao',
                 'grava': [('DCA_TB017_DISTRIBUICAO_SUMARIO', 'grava'), ('DCA_TB019_DISTRIBUICAO_MENSAL', 'grava'),
                           ('DCA_TB018_METAS_REDISTRIBUIDAS_MENSAL', 'grava')]},
                {'titulo': 'Redistribuir quando uma empresa sai',
                 'texto': 'Parte da última distribuição salva e repassa a meta da empresa que sai, proporcional aos dias '
                          'que faltam no mês e inteira nos meses seguintes.',
                 'funcao': 'calcular_redistribuicao',
                 'le': ['DCA_TB018_METAS_REDISTRIBUIDAS_MENSAL', 'DCA_TB012_METAS', 'DCA_TB001_PERIODO_AVALIACAO']},
                {'titulo': 'Salvar a redistribuição',
                 'texto': 'Acrescenta registros com a data do descredenciamento, sem apagar os anteriores.',
                 'funcao': 'salvar_redistribuicao',
                 'grava': [('DCA_TB017_DISTRIBUICAO_SUMARIO', 'grava'), ('DCA_TB019_DISTRIBUICAO_MENSAL', 'grava'),
                           ('DCA_TB018_METAS_REDISTRIBUIDAS_MENSAL', 'grava')]},
            ],
        },
        {
            'id': 'consulta_metas', 'nome': 'Consultar metas', 'icone': 'fa-chart-line',
            'quando': 'A qualquer momento. Nenhuma destas telas grava no banco.',
            'etapas': [
                {'titulo': 'Lista de metas e relatório em Excel',
                 'texto': 'Junta o resumo e o mês. O Excel acrescenta contratos, CPFs e saldo da distribuição.',
                 'funcao': 'lista_metas',
                 'le': ['DCA_TB019_DISTRIBUICAO_MENSAL', 'DCA_TB017_DISTRIBUICAO_SUMARIO', 'DCA_TB008_EDITAIS',
                        'DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB005_DISTRIBUICAO']},
                {'titulo': 'Visualizar o cálculo da redistribuição',
                 'texto': 'Demonstra o cálculo por dias úteis a partir das metas e percentuais carregados.',
                 'funcao': 'calcular_redistribuicao_completa',
                 'le': ['DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB012_METAS', 'DCA_TB013_METAS_PERIODO_AVALIATIVO',
                        'DCA_TB014_METAS_PERCENTUAIS_DISTRIBUICAO', 'DCA_TB002_EMPRESAS_PARTICIPANTES',
                        'AUX_TB004_CALENDARIO']},
                {'titulo': 'Meta Termo',
                 'texto': 'Mostra e exporta os percentuais do edital e período mais recentes.',
                 'funcao': 'buscar_meta_termo',
                 'le': ['DCA_TB021_PERCENTUAL_TERMO', 'DCA_TB017_DISTRIBUICAO_SUMARIO']},
            ],
        },
        {
            'id': 'metas_automaticas', 'nome': 'Cálculo automático de metas', 'icone': 'fa-calculator',
            'quando': 'Rota anterior às telas atuais de metas. Não há botão para ela na tela Metas de Avaliação.',
            'etapas': [
                {'titulo': 'Calcular',
                 'texto': 'Divide o orçamento do SISCOR pelos dias úteis do período e aplica o percentual de saldo de '
                          'cada empresa na distribuição.',
                 'funcao': 'calcular_metas_completas',
                 'le': ['DCA_TB001_PERIODO_AVALIACAO', 'DCA_TB008_EDITAIS', 'AUX_TB004_CALENDARIO',
                        'COR_TB002_REPROGRAMACAO_ORCAMENTARIA_SISCOR', 'DCA_TB005_DISTRIBUICAO',
                        'DCA_TB002_EMPRESAS_PARTICIPANTES']},
                {'titulo': 'Salvar',
                 'texto': 'Marca as metas antigas como excluídas e grava as novas.',
                 'funcao': 'salvar_metas',
                 'grava': [('DCA_TB009_META_AVALIACAO', 'grava'), ('DCA_TB010_META_SEMESTRAL', 'grava')]},
            ],
        },
    ],
}
