# app/utils/notificacoes.py
"""
Regras das notificações do portal: período, público-alvo, leitura e HTML permitido.

Desempenho: os avisos ativos ficam em memória por CACHE_SEG segundos. Sem aviso no ar,
a consulta feita por cada página não gera nenhuma busca nas tabelas de notificações.

Horários: DT_INICIO/DT_FIM são digitados em horário de Brasília; as leituras
(VISUALIZADO_AT) e RELER_DESDE ficam em UTC, como no restante do portal.

Compatível com Python 3.9 e 3.12.
"""
import re
import time
from datetime import datetime, timedelta, timezone
from html import escape
from html.parser import HTMLParser

from sqlalchemy import func, inspect

from app import db
from app.models.notificacao import Notificacao, NotificacaoVisualizacao
from app.models.usuario import Usuario, Empregado
from app.utils.log_seguro import log_erro, log_info

FUSO_BRASILIA = timedelta(hours=-3)
CACHE_SEG = 30             # avisos ativos em memória
CACHE_LOTACAO_SEG = 300    # área/setor do usuário em memória
INTERVALO_CONSULTA_SEG = 120

TIPOS = ('modal', 'banner')
PRIORIDADES = ('normal', 'alta', 'urgente')
ORDEM_PRIORIDADE = {'urgente': 0, 'alta': 1}
TIPOS_PUBLICO = ('PERFIL', 'AREA', 'SETOR', 'USUARIO')

_cache = {'ate': 0.0, 'avisos': []}
_lotacoes = {}
_estado = {'avancado': False}


# ---------------------------------------------------------------- horários
def agora_utc():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def agora_local():
    return agora_utc() + FUSO_BRASILIA


def para_local(dt):
    """UTC -> horário de Brasília (para exibir nas telas)."""
    return dt + FUSO_BRASILIA if dt else None


# ---------------------------------------------------------------- tabelas extras
MODELOS_INICIAIS = [
    ('Manutenção programada', 'Manutenção programada no Portal GEINC',
     'Prezados(as),\n\nO portal ficará indisponível em [DATA], das [HORA] às [HORA].\n\n'
     'Agradecemos a compreensão.', 'modal', 'alta'),
    ('Novo aplicativo', 'Novo aplicativo disponível',
     'Prezados(as),\n\nO aplicativo <b>[NOME]</b> já está disponível no portal.\n\n'
     'Em caso de dúvida, procure a equipe da GEINC.', 'modal', 'normal'),
    ('Mudança de endereço', 'Mudança temporária no endereço do Portal GEINC',
     'Prezados(as),\n\nDe [DATA] a [DATA], o portal funcionará em:\n[ENDEREÇO]\n\n'
     'Entre com o mesmo usuário e senha.', 'modal', 'alta'),
]


def _modelos_extras():
    from app.models import notificacao_extra as extra
    return (extra.NotificacaoConfig, extra.NotificacaoPublico,
            extra.NotificacaoPeriodo, extra.NotificacaoModelo)


def preparar_tabelas():
    """
    Cria as tabelas extras que faltarem. Se não houver permissão, o portal sobe do mesmo
    jeito e as notificações funcionam no modo básico (ver app/sql/notificacoes.sql).
    """
    try:
        modelos = _modelos_extras()
        existentes = set(n.upper() for n in inspect(db.engine).get_table_names(schema='BDG'))
        faltam = [m for m in modelos if m.__tablename__.upper() not in existentes]
        for modelo in faltam:
            modelo.__table__.create(db.engine, checkfirst=True)
        if modelos[3] in faltam:
            for nome, titulo, mensagem, tipo, prioridade in MODELOS_INICIAIS:
                db.session.add(modelos[3](NOME=nome, TITULO=titulo, MENSAGEM=mensagem,
                                          TIPO=tipo, PRIORIDADE=prioridade))
            db.session.commit()
        _estado['avancado'] = True
        if faltam:
            log_info('Notificações: tabelas dos recursos avançados criadas.')
    except Exception as e:
        db.session.rollback()
        _estado['avancado'] = False
        log_erro('Notificações em modo básico (execute app/sql/notificacoes.sql): {}'.format(e))
    limpar_cache()
    return _estado['avancado']


def avancado():
    return _estado['avancado']


# ---------------------------------------------------------------- HTML permitido
class _Limpador(HTMLParser):
    """Mantém só formatação simples; scripts, eventos e estilos são descartados."""
    TAGS = {'b', 'strong', 'i', 'em', 'u', 'p', 'ul', 'ol', 'li', 'h5', 'h6', 'a'}
    SOLTAS = {'br', 'hr'}
    DESCARTAR = {'script', 'style', 'iframe', 'object', 'svg', 'template', 'textarea', 'title'}
    URL = re.compile(r'https?://[^\s<>"\']+')

    def __init__(self):
        HTMLParser.__init__(self, convert_charrefs=True)
        self.saida = []
        self.abertas = []
        self.ignorando = []

    @staticmethod
    def _abrir_link(url):
        return ('<a href="{}" target="_blank" rel="noopener noreferrer" class="js-ignore-loading">'
                .format(escape(url, quote=True)))

    def handle_starttag(self, tag, attrs):
        if tag in self.DESCARTAR:
            self.ignorando.append(tag)
        if self.ignorando:
            return
        if tag in self.SOLTAS:
            self.saida.append('<{}>'.format(tag))
        elif tag == 'a':
            url = (dict(attrs).get('href') or '').strip()
            valida = re.match(r'(https?://|mailto:|/(?![/\\]))', url, re.I)
            if valida and 'a' not in self.abertas:
                self.saida.append(self._abrir_link(url))
                self.abertas.append('a')
        elif tag in self.TAGS:
            self.saida.append('<{}>'.format(tag))
            self.abertas.append(tag)

    def handle_startendtag(self, tag, attrs):
        if tag in self.SOLTAS:
            self.handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if self.ignorando:
            if tag == self.ignorando[-1]:
                self.ignorando.pop()
            return
        if tag in self.abertas:
            while self.abertas:
                atual = self.abertas.pop()
                self.saida.append('</{}>'.format(atual))
                if atual == tag:
                    break

    def handle_data(self, data):
        if self.ignorando:
            return
        if 'a' in self.abertas:
            self.saida.append(escape(data))
            return
        # Endereço digitado como texto vira link clicável
        fim = 0
        for achado in self.URL.finditer(data):
            url = achado.group(0).rstrip('.,;:!?)')
            self.saida.append(escape(data[fim:achado.start()]))
            self.saida.append(self._abrir_link(url) + escape(url) + '</a>')
            fim = achado.start() + len(url)
        self.saida.append(escape(data[fim:]))

    def resultado(self):
        while self.abertas:
            self.saida.append('</{}>'.format(self.abertas.pop()))
        return ''.join(self.saida)


def limpar_html(texto):
    """HTML seguro para exibir. Texto sem <br>/<p>/lista tem as quebras de linha mantidas."""
    texto = (texto or '').replace('\r\n', '\n').strip()
    if not re.search(r'<\s*(br|p|ul|ol)\b', texto, re.I):
        texto = texto.replace('\n', '<br>')
    limpador = _Limpador()
    limpador.feed(texto)
    limpador.close()
    return limpador.resultado()


# ---------------------------------------------------------------- carga dos avisos
def montar_avisos(notificacoes):
    """Converte notificações em dicionários, já com configuração, público e períodos."""
    ids = [n.ID for n in notificacoes]
    configs, publicos, periodos = {}, {}, {}
    if ids and avancado():
        Config, Publico, Periodo, _ = _modelos_extras()
        for c in Config.query.filter(Config.NOTIFICACAO_ID.in_(ids)):
            configs[c.NOTIFICACAO_ID] = c
        for p in Publico.query.filter(Publico.NOTIFICACAO_ID.in_(ids)):
            publicos.setdefault(p.NOTIFICACAO_ID, set()).add((p.TIPO, p.VALOR))
        for p in Periodo.query.filter(Periodo.NOTIFICACAO_ID.in_(ids)):
            periodos.setdefault(p.NOTIFICACAO_ID, []).append((p.DT_INICIO, p.DT_FIM))

    avisos = []
    for n in notificacoes:
        config = configs.get(n.ID)
        lista = sorted(periodos.get(n.ID, []), key=lambda p: p[0] or datetime.min)
        avisos.append({
            'id': n.ID,
            'titulo': n.TITULO,
            'mensagem': n.MENSAGEM,
            'html': limpar_html(n.MENSAGEM),
            'tipo': n.TIPO if n.TIPO in TIPOS else 'modal',
            'prioridade': n.PRIORIDADE if n.PRIORIDADE in PRIORIDADES else 'normal',
            'ativo': bool(n.ATIVO),
            'criado_por': n.CRIADO_POR,
            'criado_em': n.CREATED_AT,
            'periodos': lista or [(n.DT_INICIO, n.DT_FIM)],
            'publico': publicos.get(n.ID, set()),
            'confirmar': bool(config and config.EXIGE_CONFIRMACAO),
            'login': bool(config and config.EXIBIR_LOGIN),
            'reler_desde': config.RELER_DESDE if config else None,
        })
    return avisos


def limpar_cache():
    _cache['ate'] = 0.0


def avisos_ativos():
    """Avisos ligados e não excluídos (memória). O período é avaliado a cada pedido."""
    if time.monotonic() >= _cache['ate']:
        consulta = Notificacao.query.filter(Notificacao.ATIVO == True, Notificacao.DELETED_AT.is_(None))
        limite = agora_local() - timedelta(minutes=1)
        consulta = consulta.filter(db.or_(Notificacao.DT_FIM.is_(None), Notificacao.DT_FIM >= limite))
        _cache['avisos'] = montar_avisos(consulta.all())
        _cache['ate'] = time.monotonic() + CACHE_SEG
    return _cache['avisos']


# ---------------------------------------------------------------- período e leitura
def situacao(aviso):
    """
    Devolve (no_ar, valida_desde, texto).
    valida_desde (UTC): só leituras a partir daí contam. Muda quando se pede nova leitura
    ou quando começa um novo período; é isso que faz o lembrete reaparecer.
    """
    agora = agora_local()
    iniciados = [i for i, p in enumerate(aviso['periodos']) if p[0] is None or p[0] <= agora]
    desde = aviso['reler_desde']
    if not iniciados:
        return False, desde, 'Agendada' if aviso['ativo'] else 'Inativa'
    indice = iniciados[-1]
    inicio, fim = aviso['periodos'][indice]
    if indice > 0:
        inicio_utc = inicio - FUSO_BRASILIA
        desde = max(desde, inicio_utc) if desde else inicio_utc
    if not aviso['ativo']:
        return False, desde, 'Inativa'
    # O minuto final informado vale até o seu último segundo
    if fim is None or agora < fim + timedelta(minutes=1):
        return True, desde, 'No ar'
    if indice + 1 < len(aviso['periodos']):
        return False, desde, 'Aguardando próximo período'
    return False, desde, 'Encerrada'


def leitura_vale(lida_em, desde):
    return bool(lida_em and (desde is None or lida_em >= desde))


def chave_leitura(aviso, desde):
    """Identifica a rodada de leitura; o navegador usa para não reabrir o que já foi fechado."""
    marca = int(desde.replace(tzinfo=timezone.utc).timestamp()) if desde else 0
    return '{}-{}'.format(aviso['id'], marca)


def ultimas_leituras(ids, usuario_id):
    if not ids:
        return {}
    V = NotificacaoVisualizacao
    linhas = db.session.query(V.NOTIFICACAO_ID, func.max(V.VISUALIZADO_AT)).filter(
        V.USUARIO_ID == usuario_id, V.NOTIFICACAO_ID.in_(ids)).group_by(V.NOTIFICACAO_ID).all()
    return dict((i, d) for i, d in linhas)


# ---------------------------------------------------------------- público-alvo
def _sigla(valor):
    return (valor or '').strip().upper()


def _lotacao(usuario_id):
    """(área, setor) do usuário; só é consultado se algum aviso for dirigido a área/setor."""
    guardada = _lotacoes.get(usuario_id)
    if guardada and guardada[0] > time.monotonic():
        return guardada[1]
    linha = db.session.query(Empregado.sgSuperintendencia, Empregado.sgSetor).join(
        Usuario, Usuario.FK_PESSOA == Empregado.pkPessoa).filter(
        Usuario.ID == usuario_id).order_by(Empregado.DT_REFERENCIA.desc()).first()
    lotacao = (_sigla(linha[0]), _sigla(linha[1])) if linha else ('', '')
    _lotacoes[usuario_id] = (time.monotonic() + CACHE_LOTACAO_SEG, lotacao)
    return lotacao


def atende_publico(publico, usuario_id, perfil, lotacao=None):
    if not publico:
        return True
    if ('USUARIO', str(usuario_id)) in publico or ('PERFIL', perfil) in publico:
        return True
    if any(tipo in ('AREA', 'SETOR') for tipo, _ in publico):
        area, setor = lotacao or _lotacao(usuario_id)
        return ('AREA', area) in publico or ('SETOR', setor) in publico
    return False


def usuarios_do_portal():
    """Usuários ativos com perfil e lotação atual (telas administrativas)."""
    usuarios = Usuario.query.filter(Usuario.ATIVO == True, Usuario.DELETED_AT.is_(None)).order_by(
        Usuario.NOME).all()
    lotacoes = {}
    linhas = db.session.query(Empregado.pkPessoa, Empregado.sgSuperintendencia, Empregado.sgSetor).join(
        Usuario, Usuario.FK_PESSOA == Empregado.pkPessoa).order_by(Empregado.DT_REFERENCIA).all()
    for pessoa, area, setor in linhas:
        lotacoes[pessoa] = (_sigla(area), _sigla(setor))
    resultado = []
    for u in usuarios:
        area, setor = lotacoes.get(u.FK_PESSOA, ('', ''))
        resultado.append({'id': u.ID, 'nome': u.NOME, 'email': u.EMAIL, 'perfil': u.PERFIL,
                          'area': area, 'setor': setor})
    return resultado


def publico_do_aviso(aviso, usuarios):
    return [u for u in usuarios
            if atende_publico(aviso['publico'], u['id'], u['perfil'], (u['area'], u['setor']))]


# ---------------------------------------------------------------- consultas das telas
def pendentes_do_usuario(usuario_id, perfil):
    """Avisos no ar, dirigidos ao usuário e ainda não lidos; mais importantes primeiro."""
    candidatos = []
    for aviso in avisos_ativos():
        no_ar, desde, _ = situacao(aviso)
        if no_ar and atende_publico(aviso['publico'], usuario_id, perfil):
            candidatos.append((aviso, desde))
    leituras = ultimas_leituras([a['id'] for a, _ in candidatos], usuario_id)
    pendentes = [(a, d) for a, d in candidatos if not leitura_vale(leituras.get(a['id']), d)]
    pendentes.sort(key=lambda item: (ORDEM_PRIORIDADE.get(item[0]['prioridade'], 2), -item[0]['id']))
    return [{
        'id': a['id'], 'chave': chave_leitura(a, d), 'titulo': a['titulo'], 'mensagem': a['html'],
        'tipo': a['tipo'], 'prioridade': a['prioridade'], 'confirmar': a['confirmar'],
    } for a, d in pendentes]


def historico_do_usuario(usuario_id, perfil, limite=50):
    """Avisos que já foram publicados para o usuário, inclusive os encerrados."""
    notificacoes = Notificacao.query.filter(
        Notificacao.ATIVO == True, Notificacao.DELETED_AT.is_(None)
    ).order_by(Notificacao.ID.desc()).limit(limite * 4).all()
    itens = []
    for aviso in montar_avisos(notificacoes):
        no_ar, desde, texto = situacao(aviso)
        if texto != 'Agendada' and atende_publico(aviso['publico'], usuario_id, perfil):
            itens.append((aviso, no_ar, desde))
    itens = itens[:limite]
    leituras = ultimas_leituras([a['id'] for a, _, _ in itens], usuario_id)
    resultado = []
    for aviso, no_ar, desde in itens:
        lida_em = leituras.get(aviso['id'])
        lida = leitura_vale(lida_em, desde)
        resultado.append(dict(aviso, no_ar=no_ar, lida=lida, pendente=no_ar and not lida,
                              chave=chave_leitura(aviso, desde), criado_em=para_local(aviso['criado_em']),
                              lida_em=para_local(lida_em) if lida else None))
    return resultado


def avisos_tela_login():
    """Avisos marcados para a tela de login. Uma falha aqui nunca impede o login."""
    try:
        return [a for a in avisos_ativos() if a['login'] and situacao(a)[0]]
    except Exception as e:
        db.session.rollback()
        log_erro('Falha ao carregar avisos da tela de login: {}'.format(e))
        return []
