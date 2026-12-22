/* =====================================================================
   NOTIFICAÇÕES - tabelas dos recursos avançados
   Arquivo: app/sql/notificacoes.sql
   Schema:  BDG

   Só é necessário se o portal mostrar "Modo básico" na tela de Notificações:
   normalmente as tabelas são criadas sozinhas quando o portal inicia.
   Execute no mesmo banco do portal. Pode ser executado mais de uma vez.
   ===================================================================== */

IF OBJECT_ID('BDG.APK_TB013_NOTIFICACAO_CONFIG', 'U') IS NULL
BEGIN
    CREATE TABLE [BDG].[APK_TB013_NOTIFICACAO_CONFIG] (
        [NOTIFICACAO_ID] INTEGER NOT NULL, 
        [EXIGE_CONFIRMACAO] BIT NOT NULL, 
        [EXIBIR_LOGIN] BIT NOT NULL, 
        [RELER_DESDE] DATETIME NULL, 
        PRIMARY KEY ([NOTIFICACAO_ID])
    );
END
GO

IF OBJECT_ID('BDG.APK_TB014_NOTIFICACAO_PUBLICO', 'U') IS NULL
BEGIN
    CREATE TABLE [BDG].[APK_TB014_NOTIFICACAO_PUBLICO] (
        [ID] INTEGER NOT NULL IDENTITY, 
        [NOTIFICACAO_ID] INTEGER NOT NULL, 
        [TIPO] VARCHAR(10) NOT NULL, 
        [VALOR] VARCHAR(50) NOT NULL, 
        PRIMARY KEY ([ID])
    );
    CREATE INDEX [ix_BDG_APK_TB014_NOTIFICACAO_PUBLICO_NOTIFICACAO_ID] ON [BDG].[APK_TB014_NOTIFICACAO_PUBLICO] ([NOTIFICACAO_ID]);
END
GO

IF OBJECT_ID('BDG.APK_TB015_NOTIFICACAO_PERIODO', 'U') IS NULL
BEGIN
    CREATE TABLE [BDG].[APK_TB015_NOTIFICACAO_PERIODO] (
        [ID] INTEGER NOT NULL IDENTITY, 
        [NOTIFICACAO_ID] INTEGER NOT NULL, 
        [DT_INICIO] DATETIME NULL, 
        [DT_FIM] DATETIME NULL, 
        PRIMARY KEY ([ID])
    );
    CREATE INDEX [ix_BDG_APK_TB015_NOTIFICACAO_PERIODO_NOTIFICACAO_ID] ON [BDG].[APK_TB015_NOTIFICACAO_PERIODO] ([NOTIFICACAO_ID]);
END
GO

IF OBJECT_ID('BDG.APK_TB016_NOTIFICACAO_MODELO', 'U') IS NULL
BEGIN
    CREATE TABLE [BDG].[APK_TB016_NOTIFICACAO_MODELO] (
        [ID] INTEGER NOT NULL IDENTITY, 
        [NOME] VARCHAR(100) NOT NULL, 
        [TITULO] VARCHAR(200) NOT NULL, 
        [MENSAGEM] TEXT NOT NULL, 
        [TIPO] VARCHAR(20) NOT NULL, 
        [PRIORIDADE] VARCHAR(20) NOT NULL, 
        [CREATED_AT] DATETIME NULL, 
        PRIMARY KEY ([ID])
    );
    INSERT INTO BDG.APK_TB016_NOTIFICACAO_MODELO (NOME, TITULO, MENSAGEM, TIPO, PRIORIDADE, CREATED_AT)
    VALUES ('Manutenção programada', 'Manutenção programada no Portal GEINC', 'Prezados(as),' + CHAR(10) + CHAR(10) + 'O portal ficará indisponível em [DATA], das [HORA] às [HORA].' + CHAR(10) + CHAR(10) + 'Agradecemos a compreensão.', 'modal', 'alta', GETUTCDATE());
    INSERT INTO BDG.APK_TB016_NOTIFICACAO_MODELO (NOME, TITULO, MENSAGEM, TIPO, PRIORIDADE, CREATED_AT)
    VALUES ('Novo aplicativo', 'Novo aplicativo disponível', 'Prezados(as),' + CHAR(10) + CHAR(10) + 'O aplicativo <b>[NOME]</b> já está disponível no portal.' + CHAR(10) + CHAR(10) + 'Em caso de dúvida, procure a equipe da GEINC.', 'modal', 'normal', GETUTCDATE());
    INSERT INTO BDG.APK_TB016_NOTIFICACAO_MODELO (NOME, TITULO, MENSAGEM, TIPO, PRIORIDADE, CREATED_AT)
    VALUES ('Mudança de endereço', 'Mudança temporária no endereço do Portal GEINC', 'Prezados(as),' + CHAR(10) + CHAR(10) + 'De [DATA] a [DATA], o portal funcionará em:' + CHAR(10) + '[ENDEREÇO]' + CHAR(10) + CHAR(10) + 'Entre com o mesmo usuário e senha.', 'modal', 'alta', GETUTCDATE());
END
GO
