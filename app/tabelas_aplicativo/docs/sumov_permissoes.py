# -*- coding: utf-8 -*-
"""
Documentação das tabelas das Permissões da SUMOV.

Colunas, tipos, chaves, linhas e datas são lidos ao vivo do SQL Server
(ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'sumov_permissoes',
    'nome': 'Permissões da SUMOV',
    'icone': 'fa-user-lock',
    'endpoint_voltar': 'sumov.permissoes',
    'resumo': (
        'Define quais aplicativos da SUMOV cada pessoa da área pode abrir.'
    ),
    'nota_sem_temporarias': (
        'Esta tela não usa tabelas temporárias nem de transição. Quem não tem linha gravada na tabela de permissões tem '
        'acesso a tudo.'
    ),

    'arquivos': [
        'app/routes/sumov_routes.py',
        'app/utils/permissoes_sumov.py',
        'app/models/permissao_sistema.py',
        'app/models/usuario.py',
        'app/utils/audit.py',
    ],
    'rotas': {'app/routes/sumov_routes.py': ['/permissoes']},

    'tabelas': [
        # ---------------- Entrada ----------------
        {
            'nome': 'PES_TB001_EMPREGADOS', 'categoria': 'ENTRADA', 'titulo': 'Empregados',
            'guarda': 'A área, o setor e o cargo de cada empregado.',
            'origem': 'Carga do cadastro de pessoal. O portal só lê.',
            'quando': 'Ao abrir a tela de permissões e ao salvar.',
            'uso': 'Diz quem é da SUMOV e quem é o Superintendente.',
            'obs': 'Se a pessoa aparece mais de uma vez, vale a DT_REFERENCIA mais recente.',
        },

        # ---------------- Cadastro ----------------
        {
            'nome': 'APK_TB005_PERMISSOES_SISTEMA', 'categoria': 'CADASTRO', 'titulo': 'Permissões de acesso',
            'guarda': 'Uma linha por pessoa e aplicativo, com acesso liberado ou retirado.',
            'origem': 'Gravada por esta tela e por Gerenciar Usuários.',
            'quando': 'Ao ligar ou desligar um aplicativo.',
            'uso': 'É consultada em cada tela da SUMOV para mostrar os cartões e barrar quem não tem acesso.',
            'obs': 'Os aplicativos da SUMOV usam em SISTEMA a chave que começa por sumov_ (ex.: sumov_laudos). '
                   'O valor sumov, sozinho, é o acesso à SUMOV inteira.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB002_USUARIOS', 'categoria': 'APOIO', 'titulo': 'Usuários do portal',
            'guarda': 'Nome, e-mail, perfil e o vínculo com o empregado.',
            'origem': 'Cadastro de usuários do portal.',
            'quando': 'Ao abrir a tela de permissões e ao salvar.',
            'uso': 'Monta a lista de pessoas. Só entram usuários ativos.',
        },
        {
            'nome': 'APK_TB006_PERMISSOES_AREA', 'categoria': 'APOIO', 'titulo': 'Permissões por área',
            'guarda': 'Acesso aos sistemas do portal por área.',
            'origem': 'Permissões por área, em Gerenciar Usuários.',
            'quando': 'Não é consultada por esta tela.',
            'uso': 'Está no mesmo arquivo do modelo de permissões e não muda o acesso aos aplicativos da SUMOV.',
        },
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e os dados antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada acesso liberado ou retirado.',
            'uso': 'Registra quem mudou a permissão, de qual pessoa e de quais aplicativos.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'gerenciar', 'nome': 'Liberar e retirar', 'icone': 'fa-user-lock',
            'quando': 'Quando admin, moderador ou o Superintendente da SUMOV abre a tela Permissões.',
            'etapas': [
                {
                    'titulo': 'Listar as pessoas', 'funcao': 'listar_pessoas',
                    'texto': 'Junta os usuários ativos com o cadastro de empregados, fica com quem é da SUMOV e marca o que foi '
                             'retirado de cada um.',
                    'le': ['APK_TB002_USUARIOS', 'PES_TB001_EMPREGADOS', 'APK_TB005_PERMISSOES_SISTEMA'],
                },
                {
                    'titulo': 'Gravar a mudança', 'funcao': 'salvar',
                    'texto': 'Confere a pessoa e o aplicativo, atualiza ou cria a linha da permissão e registra na auditoria.',
                    'le': ['APK_TB005_PERMISSOES_SISTEMA'],
                    'grava': [('APK_TB005_PERMISSOES_SISTEMA', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
        {
            'id': 'bloqueio', 'nome': 'Conferir o acesso', 'icone': 'fa-shield-alt',
            'quando': 'A cada tela aberta na SUMOV.',
            'etapas': [
                {
                    'titulo': 'Barrar quem não tem acesso', 'funcao': 'bloquear_sem_acesso',
                    'texto': 'Procura o que foi retirado da pessoa, esconde os cartões e volta ao menu se ela digitar o endereço.',
                    'le': ['APK_TB005_PERMISSOES_SISTEMA'],
                },
            ],
        },
    ],
}
