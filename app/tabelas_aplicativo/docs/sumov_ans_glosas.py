# -*- coding: utf-8 -*-
"""
Documentação das tabelas de Faturamento - ANS Glosas (SUMOV).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

_AUDITORIA = [('MOV_TB058_ANS_AUDITORIA_EVENTO', 'grava'), ('MOV_TB059_ANS_AUDITORIA_ALTERACAO', 'grava'),
              ('MOV_TB060_ANS_AUDITORIA_VERSAO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')]

DOC = {
    'chave': 'sumov_ans_glosas',
    'nome': 'ANS Glosas',
    'icone': 'fa-clipboard-check',
    'endpoint_voltar': 'sumov.ans_glosas',
    'resumo': (
        'Analisa as justificativas das ocorrências de cada apuração, aplica advertência, reincidência e reiteração por grupo '
        'e conclui a apuração.'
    ),
    'nota_sem_temporarias': (
        'Este subaplicativo não usa tabelas temporárias nem de transição. A TB049 é refeita por grupo a cada penalidade '
        'aplicada, mas o conteúdo fica guardado como resultado.'
    ),

    'descricoes': {'ENTRADA': 'Chegam prontas de outros sistemas ou cargas. A tela só completa a análise.'},

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/models/ans_apuracao.py',
        'app/models/ans_previas.py',
        'app/models/ans_auditoria.py',
        'app/utils/ans_auditoria.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/faturamento/ans-glosas']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'MOV_TB045_ANS_APURACAO', 'categoria': 'ENTRADA', 'titulo': 'Ocorrências da apuração',
            'guarda': 'As ocorrências de cada data de apuração, com o resultado da análise e as penalidades.',
            'origem': 'Carga externa, uma por data de apuração. A tela não inclui linhas.',
            'quando': 'A carga traz as ocorrências; a tela preenche a análise, o prazo e as penalidades.',
            'uso': 'É a tabela central: dela saem as listas, os percentuais, as penalidades e o histórico.',
            'obs': 'JUST_ACEITA vazio significa pendente. As penalidades são marcadas com 1 ou 0, cada uma com a sua data.',
        },
        {
            'nome': 'MOV_TB059_PREVIAS_ANS_GLOSA_FATURAMENTO', 'categoria': 'ENTRADA', 'titulo': 'Prévias das glosas',
            'curto': 'MOV_TB059 Prévias',
            'guarda': 'As ocorrências que devem entrar na próxima apuração.',
            'origem': 'Carga externa. O portal só lê.',
            'quando': 'Ao abrir ou exportar as prévias.',
            'uso': 'Permite acompanhar as ocorrências antes da apuração.',
            'obs': 'Existe outra tabela com o mesmo número TB059: a de alterações da auditoria.',
        },

        # ---------------- Parâmetros ----------------
        {
            'nome': 'MOV_TB043_ANS_ITENS_FATURAMENTO', 'categoria': 'PARAMETRO', 'titulo': 'Itens, grupos e prazos',
            'guarda': 'Os itens de serviço, o grupo de cada um e o prazo em dias.',
            'origem': 'Cadastro mantido fora do portal.',
            'quando': 'Ao abrir a tela e ao calcular.',
            'uso': 'Agrupa as ocorrências e define o prazo usado para dizer se houve atraso.',
        },
        {
            'nome': 'MOV_TB061_TARIFA_PRESTADOR', 'categoria': 'PARAMETRO', 'titulo': 'Tarifa do prestador',
            'guarda': 'O valor da tarifa por data.',
            'origem': 'As datas são cadastradas fora do portal; o botão Alterar Tarifa muda o valor da última.',
            'quando': 'Na exportação das penalidades e ao alterar a tarifa.',
            'uso': 'É a base do valor: 10% na reincidência e 25% na reiteração.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'MOV_TB048_ANS_JUSTIFICATIVA_PRESTADORA', 'categoria': 'CADASTRO', 'titulo': 'Resposta da prestadora',
            'guarda': 'O retorno da prestadora e a manifestação da GEADI, por ocorrência e data.',
            'origem': 'Digitada na tela.',
            'quando': 'Ao salvar. Se já existe texto para a ocorrência, ele é substituído.',
            'uso': 'Aparece no histórico da ocorrência.',
        },
        {
            'nome': 'MOV_TB053_DT_APLICACAO_GLOSA', 'categoria': 'CADASTRO', 'titulo': 'Data de aplicação da glosa',
            'guarda': 'A data em que a glosa de cada apuração foi aplicada.',
            'origem': 'Digitada na tela.',
            'quando': 'Depois da conclusão. Uma data por apuração, que pode ser corrigida.',
            'uso': 'Informa quando a glosa passou a valer.',
        },

        # ---------------- Views ----------------
        {
            'nome': 'MOV_VW008_PREVIA_ANS', 'categoria': 'VIEW', 'titulo': 'Prévia para comparação',
            'guarda': 'As ocorrências previstas para cada data de referência.',
            'quando': 'Ao abrir Prévia x Apuração.',
            'uso': 'Mostra o que estava na prévia e não entrou na apuração da mesma data.',
        },

        # ---------------- Resultado ----------------
        {
            'nome': 'MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'categoria': 'RESULTADO', 'titulo': 'Penalidades por grupo',
            'guarda': 'A quantidade de ocorrências penalizadas por data, grupo e penalidade.',
            'origem': 'Gravada quando uma penalidade é aplicada ou editada.',
            'quando': 'O registro do mesmo grupo, data e penalidade é apagado e gravado de novo.',
            'uso': 'Mostra quais penalidades cada grupo já recebeu.',
            'obs': 'Penalidade 1 = advertência, 2 = reincidência, 3 = reiteração.',
        },
        {
            'nome': 'MOV_TB046_ANS_CONCLUSAO', 'categoria': 'RESULTADO', 'titulo': 'Conclusão da apuração',
            'guarda': 'Quem concluiu, quando e os totais de ocorrências, grupos e penalidades.',
            'origem': 'Botão Concluir.',
            'quando': 'Uma vez por data de apuração.',
            'uso': 'Marca a apuração como concluída e libera a data de aplicação da glosa.',
            'obs': 'O portal não bloqueia a conclusão se ainda houver ocorrência pendente.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'MOV_TB058_ANS_AUDITORIA_EVENTO', 'categoria': 'APOIO', 'titulo': 'Auditoria: eventos',
            'guarda': 'Cada ação feita na tela, com usuário, data, parâmetros e se deu certo.',
            'origem': 'Gravada pelo próprio subaplicativo.',
            'quando': 'A cada acesso e a cada ação, inclusive as que falham.',
            'uso': 'É a lista principal da tela Auditoria.',
            'obs': 'Só recebe inclusões: o código nunca altera nem apaga.',
        },
        {
            'nome': 'MOV_TB059_ANS_AUDITORIA_ALTERACAO', 'categoria': 'APOIO', 'titulo': 'Auditoria: campos alterados',
            'curto': 'MOV_TB059 Auditoria',
            'guarda': 'O valor anterior e o novo de cada campo alterado.',
            'origem': 'Comparação entre os dados antes e depois da ação.',
            'quando': 'A cada ação que muda dados.',
            'uso': 'Mostra o detalhe de cada evento.',
            'obs': 'Só recebe inclusões. Não confundir com a TB059 das prévias.',
        },
        {
            'nome': 'MOV_TB060_ANS_AUDITORIA_VERSAO', 'categoria': 'APOIO', 'titulo': 'Auditoria: versões do registro',
            'guarda': 'A cópia completa do registro a cada mudança, com número de versão.',
            'origem': 'Gravada pelo próprio subaplicativo.',
            'quando': 'A cada ação que muda dados.',
            'uso': 'Permite ver como o registro estava em qualquer momento.',
            'obs': 'Só recebe inclusões.',
        },
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada ação que muda dados.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'analisar', 'nome': 'Analisar justificativas', 'icone': 'fa-tasks',
            'quando': 'Quando chega uma nova data de apuração.',
            'etapas': [
                {
                    'titulo': 'Abrir a apuração', 'funcao': 'ans_glosas',
                    'texto': 'Mostra as ocorrências por grupo, as pendências, os percentuais e se a apuração já foi concluída.',
                    'le': ['MOV_TB045_ANS_APURACAO', 'MOV_TB043_ANS_ITENS_FATURAMENTO',
                           'MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'MOV_TB046_ANS_CONCLUSAO', 'MOV_TB053_DT_APLICACAO_GLOSA'],
                    'grava': [('MOV_TB058_ANS_AUDITORIA_EVENTO', 'grava')],
                },
                {
                    'titulo': 'Aceitar ou rejeitar', 'funcao': 'ans_glosas_salvar',
                    'texto': 'Grava a decisão e calcula os dias e se ficou no prazo do item. Pode ser feito um a um ou em lote.',
                    'le': ['MOV_TB043_ANS_ITENS_FATURAMENTO'],
                    'grava': [('MOV_TB045_ANS_APURACAO', 'atualiza')] + _AUDITORIA,
                },
                {
                    'titulo': 'Registrar a resposta da prestadora', 'funcao': 'ans_glosas_salvar_justificativa_prestadora',
                    'texto': 'Guarda o retorno da prestadora e a manifestação da GEADI.',
                    'grava': [('MOV_TB048_ANS_JUSTIFICATIVA_PRESTADORA', 'grava')] + _AUDITORIA,
                },
            ],
        },
        {
            'id': 'penalizar', 'nome': 'Aplicar penalidades', 'icone': 'fa-gavel',
            'quando': 'Depois de analisar as ocorrências do grupo.',
            'etapas': [
                {
                    'titulo': 'Advertência', 'funcao': 'ans_glosas_aplicar_advertencia',
                    'texto': 'Aplicada ao grupo com mais de 10% das ocorrências fora do prazo e com justificativa rejeitada.',
                    'le': ['MOV_TB045_ANS_APURACAO', 'MOV_TB043_ANS_ITENS_FATURAMENTO'],
                    'grava': [('MOV_TB045_ANS_APURACAO', 'atualiza'), ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'apaga'),
                              ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'grava')] + _AUDITORIA,
                },
                {
                    'titulo': 'Reincidência', 'funcao': 'ans_glosas_aplicar_reincidencia',
                    'texto': 'Marca as ocorrências que já tinham advertência na apuração anterior.',
                    'le': ['MOV_TB045_ANS_APURACAO'],
                    'grava': [('MOV_TB045_ANS_APURACAO', 'atualiza'), ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'apaga'),
                              ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'grava')] + _AUDITORIA,
                },
                {
                    'titulo': 'Reiteração', 'funcao': 'ans_glosas_aplicar_reiteracao',
                    'texto': 'Marca as ocorrências que já eram reincidentes na apuração anterior.',
                    'le': ['MOV_TB045_ANS_APURACAO'],
                    'grava': [('MOV_TB045_ANS_APURACAO', 'atualiza'), ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'apaga'),
                              ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'grava')] + _AUDITORIA,
                },
                {
                    'titulo': 'Ajustar uma ocorrência', 'funcao': 'ans_glosas_editar_campo',
                    'texto': 'Liga ou desliga uma penalidade de uma única ocorrência e refaz o total do grupo.',
                    'le': ['MOV_TB045_ANS_APURACAO'],
                    'grava': [('MOV_TB045_ANS_APURACAO', 'atualiza'), ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'apaga'),
                              ('MOV_TB049_ANS_PENALIDADES_CONCLUIDAS', 'grava')] + _AUDITORIA,
                },
            ],
        },
        {
            'id': 'concluir', 'nome': 'Concluir e exportar', 'icone': 'fa-lock',
            'quando': 'Quando a apuração termina.',
            'etapas': [
                {
                    'titulo': 'Concluir', 'funcao': 'ans_glosas_concluir',
                    'texto': 'Grava os totais da apuração com o usuário e a hora. Uma apuração só é concluída uma vez.',
                    'le': ['MOV_TB046_ANS_CONCLUSAO', 'MOV_TB045_ANS_APURACAO'],
                    'grava': [('MOV_TB046_ANS_CONCLUSAO', 'grava')] + _AUDITORIA,
                },
                {
                    'titulo': 'Informar a data da glosa', 'funcao': 'ans_glosas_salvar_dt_aplicacao',
                    'texto': 'Guarda ou corrige a data em que a glosa foi aplicada.',
                    'grava': [('MOV_TB053_DT_APLICACAO_GLOSA', 'grava')] + _AUDITORIA,
                },
                {
                    'titulo': 'Alterar a tarifa', 'funcao': 'ans_glosas_alterar_tarifa',
                    'texto': 'Muda o valor da última data cadastrada.',
                    'le': ['MOV_TB061_TARIFA_PRESTADOR'],
                    'grava': [('MOV_TB061_TARIFA_PRESTADOR', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Exportar as penalidades', 'funcao': 'ans_glosas_exportar_penalidades',
                    'texto': 'Gera o Excel com as penalidades da apuração e o valor de cada uma.',
                    'le': ['MOV_TB045_ANS_APURACAO', 'MOV_TB043_ANS_ITENS_FATURAMENTO', 'MOV_TB061_TARIFA_PRESTADOR'],
                    'grava': [('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'consultar', 'nome': 'Consultar', 'icone': 'fa-search',
            'quando': 'Para acompanhar prévias, histórico e auditoria.',
            'etapas': [
                {
                    'titulo': 'Prévias', 'funcao': 'ans_glosas_previas',
                    'texto': 'Lista e exporta as ocorrências previstas.',
                    'le': ['MOV_TB059_PREVIAS_ANS_GLOSA_FATURAMENTO'],
                },
                {
                    'titulo': 'Prévia x Apuração', 'funcao': 'previa_fora_da_apuracao',
                    'texto': 'Mostra o que estava na prévia e não está na apuração da mesma data.',
                    'le': ['MOV_VW008_PREVIA_ANS', 'MOV_TB045_ANS_APURACAO'],
                },
                {
                    'titulo': 'Histórico da ocorrência', 'funcao': 'ans_glosas_historico',
                    'texto': 'Mostra a ocorrência em todas as apurações, com as respostas da prestadora.',
                    'le': ['MOV_TB045_ANS_APURACAO', 'MOV_TB043_ANS_ITENS_FATURAMENTO',
                           'MOV_TB048_ANS_JUSTIFICATIVA_PRESTADORA'],
                },
                {
                    'titulo': 'Auditoria', 'funcao': 'ans_glosas_auditoria',
                    'texto': 'Lista os eventos, os campos alterados e as versões de cada registro.',
                    'le': ['MOV_TB058_ANS_AUDITORIA_EVENTO', 'MOV_TB059_ANS_AUDITORIA_ALTERACAO',
                           'MOV_TB060_ANS_AUDITORIA_VERSAO'],
                },
            ],
        },
    ],
}
