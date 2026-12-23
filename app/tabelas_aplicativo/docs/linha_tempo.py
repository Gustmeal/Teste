# -*- coding: utf-8 -*-
"""
Documentação das tabelas da Linha do Tempo (GECRE).

Colunas, tipos, chaves, linhas, datas e as tabelas que cada view consulta são
lidos ao vivo do SQL Server (ver app/tabelas_aplicativo/motor.py).

Compatível com Python 3.9 e 3.12.
"""

DOC = {
    'chave': 'linha_tempo',
    'nome': 'Linha do Tempo (GECRE)',
    'icone': 'fa-calendar-alt',
    'endpoint_voltar': 'linha_tempo.index',
    'resumo': 'Registro dos eventos históricos da GECRE, organizados por ano e numerados na ordem em que são incluídos.',
    'nota_sem_temporarias': (
        'Este aplicativo não usa tabelas de entrada, parâmetros, transição nem temporárias: tudo o que ele mostra é digitado '
        'na tela e fica em uma única tabela.'
    ),

    'arquivos': [
        'app/routes/linha_tempo_routes.py',
        'app/models/linha_tempo.py',
        'app/utils/audit.py',
    ],

    'tabelas': [
        # ---------------- Cadastro ----------------
        {
            'nome': 'COM_TB076_LINHA_DO_TEMPO', 'categoria': 'CADASTRO', 'titulo': 'Eventos',
            'guarda': 'Uma linha por evento, com o ano, o número do item e a descrição de até 300 caracteres.',
            'origem': 'Formulário de Novo Evento.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Alimenta a linha do tempo e os totais da tela.',
            'obs': 'Ano e item identificam o evento e não mudam na edição. O item é o maior do ano mais 1. A exclusão apaga a '
                   'linha; a descrição fica guardada só no registro de auditoria.',
        },

        # ---------------- Apoio ----------------
        {
            'nome': 'APK_TB001_AUDIT_LOG', 'categoria': 'APOIO', 'titulo': 'Registro de auditoria',
            'guarda': 'Quem fez, o que fez, quando e, na edição, a descrição antes e depois.',
            'origem': 'Gravada pela função registrar_log.',
            'quando': 'A cada inclusão, edição ou exclusão.',
            'uso': 'Rastreia as ações dos usuários em todo o portal.',
        },
    ],

    'temporarias': [],

    'processos': [
        {
            'id': 'eventos', 'nome': 'Eventos', 'icone': 'fa-calendar-alt',
            'quando': 'Sempre que há um fato a registrar ou corrigir.',
            'etapas': [
                {
                    'titulo': 'Mostrar a linha do tempo', 'funcao': 'index',
                    'texto': 'Lê todos os eventos, do ano mais recente para o mais antigo, e agrupa por ano.',
                    'le': ['COM_TB076_LINHA_DO_TEMPO'],
                },
                {
                    'titulo': 'Numerar o evento', 'funcao': 'obter_proximo_item',
                    'texto': 'Ao informar o ano, busca o maior item daquele ano e soma 1.',
                    'le': ['COM_TB076_LINHA_DO_TEMPO'],
                },
                {
                    'titulo': 'Incluir', 'funcao': 'novo_evento',
                    'texto': 'Confere o ano (1900 a 2100) e o tamanho da descrição e grava o evento.',
                    'grava': [('COM_TB076_LINHA_DO_TEMPO', 'grava'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Editar', 'funcao': 'editar_evento',
                    'texto': 'Troca somente a descrição.',
                    'le': ['COM_TB076_LINHA_DO_TEMPO'],
                    'grava': [('COM_TB076_LINHA_DO_TEMPO', 'atualiza'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
                {
                    'titulo': 'Excluir', 'funcao': 'excluir_evento',
                    'texto': 'Apaga o evento. Os outros itens do ano mantêm o número.',
                    'le': ['COM_TB076_LINHA_DO_TEMPO'],
                    'grava': [('COM_TB076_LINHA_DO_TEMPO', 'apaga'), ('APK_TB001_AUDIT_LOG', 'grava')],
                },
            ],
        },
    ],
}
