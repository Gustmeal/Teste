# app/models/notificacao_extra.py
"""
Tabelas dos recursos avançados das notificações.

NÃO importar no create_app antes do db.create_all(): quem cria estas tabelas é
app/utils/notificacoes.py -> preparar_tabelas(), que trata a falta de permissão sem
impedir o portal de subir.

Compatível com Python 3.9 e 3.12.
"""
from datetime import datetime
from app import db


class NotificacaoConfig(db.Model):
    """Opções extras do aviso (no máximo uma linha por notificação)."""
    __tablename__ = 'APK_TB013_NOTIFICACAO_CONFIG'
    __table_args__ = {'schema': 'BDG'}

    NOTIFICACAO_ID = db.Column(db.Integer, primary_key=True, autoincrement=False)
    EXIGE_CONFIRMACAO = db.Column(db.Boolean, nullable=False, default=False)
    EXIBIR_LOGIN = db.Column(db.Boolean, nullable=False, default=False)
    RELER_DESDE = db.Column(db.DateTime, nullable=True)  # UTC: leituras anteriores deixam de valer


class NotificacaoPublico(db.Model):
    """Público-alvo. Sem linhas = todos os usuários. TIPO: PERFIL, AREA, SETOR ou USUARIO."""
    __tablename__ = 'APK_TB014_NOTIFICACAO_PUBLICO'
    __table_args__ = {'schema': 'BDG'}

    ID = db.Column(db.Integer, primary_key=True, autoincrement=True)
    NOTIFICACAO_ID = db.Column(db.Integer, nullable=False, index=True)
    TIPO = db.Column(db.String(10), nullable=False)
    VALOR = db.Column(db.String(50), nullable=False)


class NotificacaoPeriodo(db.Model):
    """Períodos de exibição, só quando há mais de um (horário de Brasília)."""
    __tablename__ = 'APK_TB015_NOTIFICACAO_PERIODO'
    __table_args__ = {'schema': 'BDG'}

    ID = db.Column(db.Integer, primary_key=True, autoincrement=True)
    NOTIFICACAO_ID = db.Column(db.Integer, nullable=False, index=True)
    DT_INICIO = db.Column(db.DateTime, nullable=True)
    DT_FIM = db.Column(db.DateTime, nullable=True)


class NotificacaoModelo(db.Model):
    """Textos prontos para reaproveitar."""
    __tablename__ = 'APK_TB016_NOTIFICACAO_MODELO'
    __table_args__ = {'schema': 'BDG'}

    ID = db.Column(db.Integer, primary_key=True, autoincrement=True)
    NOME = db.Column(db.String(100), nullable=False)
    TITULO = db.Column(db.String(200), nullable=False)
    MENSAGEM = db.Column(db.Text, nullable=False)
    TIPO = db.Column(db.String(20), nullable=False, default='modal')
    PRIORIDADE = db.Column(db.String(20), nullable=False, default='normal')
    CREATED_AT = db.Column(db.DateTime, default=datetime.utcnow)
