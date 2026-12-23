# -*- coding: utf-8 -*-
"""
Tabelas por aplicativo: cada aplicativo do portal tem um botão que abre a
página com as tabelas dele e o caminho que o dado percorre.

Para incluir outro aplicativo (ou subaplicativo da SUMOV):
  1) criar app/tabelas_aplicativo/docs/<chave>.py com um dicionário DOC;
  2) acrescentar a chave em APLICATIVOS_DOCUMENTADOS;
     (se o arquivo de rotas atende vários subaplicativos, usar 'rotas' para
     dizer quais endereços são deste, ex.: {'app/routes/x.py': ['/endereco']});
  3) incluir tabelas_aplicativo/_botao.html na página do aplicativo.

Compatível com Python 3.9 e 3.12.
"""

import importlib

# Quem enxerga o botão e a página (mesma regra do Catálogo e da Modelagem de Dados)
PERFIS_PERMITIDOS = ('admin', 'moderador')

APLICATIVOS_DOCUMENTADOS = ('credenciamento', 'contas_contabeis', 'codigos_contabeis',
                            'depositos_judiciais', 'boletim_financeiro', 'custo_oportunidade',
                            'titulo_cvs', 'analise_financeira_pf', 'fatura_caixa',
                            'inclusao_pendencias', 'pendencia_retencao', 'cobrado_repassado',
                            'indicadores', 'linha_tempo', 'demonstrativo_sucor',
                            # SUMOV: uma página por subaplicativo
                            'sumov_despesas', 'sumov_siscalculo', 'sumov_deliberacao',
                            'sumov_penalidade_ans', 'sumov_analise_ocorrencias', 'sumov_ans_glosas',
                            'sumov_vendas', 'sumov_movimentacao', 'sumov_laudos',
                            'sumov_permissoes')


def obter_documentacao(chave):
    """Devolve o DOC do aplicativo ou None se ele ainda não foi documentado."""
    if chave not in APLICATIVOS_DOCUMENTADOS:
        return None
    modulo = importlib.import_module('app.tabelas_aplicativo.docs.' + chave)
    return modulo.DOC
