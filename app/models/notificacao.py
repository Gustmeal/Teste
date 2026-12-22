# app/models/notificacao.py
"""
Notificações administrativas (tabelas principais).
As regras de exibição (período, público, leitura) ficam em app/utils/notificacoes.py e
as tabelas dos recursos avançados em app/models/notificacao_extra.py.

Compatível com Python 3.9 e 3.12.
"""
from datetime import datetime
from app import db


class Notificacao(db.Model):
    """Aviso exibido aos usuários do portal."""
    __tablename__ = 'APK_TB010_NOTIFICACOES'
    __table_args__ = {'schema': 'BDG'}

    ID = db.Column(db.Integer, primary_key=True, autoincrement=True)
    TITULO = db.Column(db.String(200), nullable=False)
    MENSAGEM = db.Column(db.Text, nullable=False)
    TIPO = db.Column(db.String(20), default='modal')
    PRIORIDADE = db.Column(db.String(20), default='normal')
    ATIVO = db.Column(db.Boolean, default=True)
    CRIADO_POR = db.Column(db.Integer, nullable=False)  # SEM FOREIGN KEY
    DT_INICIO = db.Column(db.DateTime, nullable=True)   # horário de Brasília
    DT_FIM = db.Column(db.DateTime, nullable=True)      # horário de Brasília
    CREATED_AT = db.Column(db.DateTime, default=datetime.utcnow)
    UPDATED_AT = db.Column(db.DateTime, onupdate=datetime.utcnow)
    DELETED_AT = db.Column(db.DateTime, nullable=True)

    def __repr__(self):
        return f'<Notificacao {self.ID} - {self.TITULO}>'


class NotificacaoVisualizacao(db.Model):
    """Leitura de um aviso por um usuário (VISUALIZADO_AT em UTC)."""
    __tablename__ = 'APK_TB011_NOTIFICACAO_VISUALIZACAO'
    __table_args__ = {'schema': 'BDG'}

    ID = db.Column(db.Integer, primary_key=True, autoincrement=True)
    NOTIFICACAO_ID = db.Column(db.Integer, db.ForeignKey('BDG.APK_TB010_NOTIFICACOES.ID'), nullable=False)
    USUARIO_ID = db.Column(db.Integer, nullable=False)  # SEM FOREIGN KEY
    VISUALIZADO_AT = db.Column(db.DateTime, default=datetime.utcnow)

    def __repr__(self):
        return f'<NotificacaoVisualizacao Notif:{self.NOTIFICACAO_ID} User:{self.USUARIO_ID}>'
