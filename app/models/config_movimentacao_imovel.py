# -*- coding: utf-8 -*-
"""
Model: app/models/config_movimentacao_imovel.py
Configurações do aplicativo Movimentação de Imóvel (SUMOV).

A tabela é criada automaticamente pelo db.create_all() do create_app().

Compatível com Python 3.9 e 3.12.
"""

from datetime import datetime

from app import db


class ConfigMovimentacaoImovel(db.Model):
    """
    Tabela chave/valor BDG.MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL.

    Chaves usadas hoje:
      - LIBERA_CAMPOS_GEIMO : 'S' = campos da GEIMO liberados provisoriamente
        para todos os usuários; 'N' (ou sem registro) = regra normal.

    Estrutura:
      - CHAVE         varchar(50)   NOT NULL  *chave (PK)
      - VALOR         varchar(20)   NULL
      - USUARIO_ID    int           NULL      (quem alterou por último)
      - USUARIO_NOME  nvarchar(150) NULL
      - DT_UPDATE     datetime      NOT NULL
    """
    __tablename__ = 'MOV_TB063_CONFIG_MOVIMENTACAO_IMOVEL'
    __table_args__ = {'schema': 'BDG'}

    CHAVE_LIBERA_GEIMO = 'LIBERA_CAMPOS_GEIMO'

    CHAVE = db.Column(db.String(50), primary_key=True, nullable=False)
    VALOR = db.Column(db.String(20), nullable=True)
    USUARIO_ID = db.Column(db.Integer, nullable=True)
    USUARIO_NOME = db.Column(db.Unicode(150), nullable=True)
    DT_UPDATE = db.Column(db.DateTime, nullable=False, default=datetime.now)

    def __repr__(self):
        return f'<ConfigMovimentacaoImovel {self.CHAVE}={self.VALOR}>'

    @staticmethod
    def obter_liberacao_geimo():
        """Retorna o registro da liberação provisória da GEIMO, ou None."""
        return ConfigMovimentacaoImovel.query.filter_by(
            CHAVE=ConfigMovimentacaoImovel.CHAVE_LIBERA_GEIMO
        ).first()

    @staticmethod
    def salvar_liberacao_geimo(liberar, usuario_id, usuario_nome):
        """Liga (True) ou desliga (False) a liberação provisória da GEIMO."""
        reg = ConfigMovimentacaoImovel.obter_liberacao_geimo()
        if not reg:
            reg = ConfigMovimentacaoImovel(CHAVE=ConfigMovimentacaoImovel.CHAVE_LIBERA_GEIMO)
            db.session.add(reg)
        reg.VALOR = 'S' if liberar else 'N'
        reg.USUARIO_ID = usuario_id
        reg.USUARIO_NOME = usuario_nome
        reg.DT_UPDATE = datetime.now()
        db.session.commit()
        return reg
