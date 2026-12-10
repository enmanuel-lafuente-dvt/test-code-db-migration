-- ========================================================================================================================================
-- Author:             Pablo Martinez Aragon
-- Create date:        2020-12-10
-- Description:        This Procedure returns the sum Stake transactions split by bet leg for every ticket settled during the stated timestamps.
-- Updates: 
--   2022-06-07, Jesús M. Gutiérrez, Añadimos en la tabla de control el campo de fecha/hora de la transacción
--   2022-05-31, Jesús M. Gutiérrez, Nueva tabla de control para datos de tickets de transcciones que no existen en patas.
-- =========================================================================================================================================

CREATE PROCEDURE [etl].[sp_GetTransaccionesPataPlaytechMexico]
    @startdate DATETIME
AS
BEGIN
    SET NOCOUNT ON;

    -- =====================================================================
    -- 1. DECLARACIÓN Y CÁLCULO DE VARIABLES DE TIEMPO
    -- =====================================================================
    DECLARE @enddate     DATETIME = DATEADD(HOUR, 1, @startdate);
    DECLARE @n_startdate INT;
    DECLARE @n_enddate   INT;

    -- Formateo de fechas a formato entero (YYYYMMDDHH)
    SET @n_startdate = CONVERT(INT, CONVERT(VARCHAR, @startdate, 112) 
                         + RIGHT('00' + CONVERT(VARCHAR, DATEPART(HOUR, @startdate)), 2));
                         
    SET @n_enddate   = CONVERT(INT, CONVERT(VARCHAR, DATEADD(HOUR, 0, @enddate), 112) 
                         + RIGHT('00' + CONVERT(VARCHAR, DATEPART(HOUR, @enddate)), 2));

    -- =====================================================================
    -- 2. DEFINICIÓN DE TABLA TEMPORAL PRINCIPAL
    -- =====================================================================
    DECLARE @TempTransactions TABLE (
        [IdTicket]                   BIGINT,
        [IdSistema]                  TINYINT,
        [CustBetId]                  INT,
        [NodoRootId]                 INT,
        [BetSlipId]                  INT,
        [LegNumber]                  INT,
        [PartNumber]                 INT,
        [ContactoSistemaId]          INT,
        [ContactoNodoId]             INT,
        [ContactoCdrId]              UNIQUEIDENTIFIER,
        [Username]                   NVARCHAR(100),
        [PartnerDynId]               UNIQUEIDENTIFIER,
        [Pais]                       NVARCHAR(50),
        [Zona Horaria]               NVARCHAR(50),
        [Hora Inicio Jornada Negocio] INT,
        [MultiplicadorInicial]       DECIMAL(20,6),
        [MultiplicadorResolucion]    DECIMAL(20,6),
        [StatusPronostico]           INT,
        [Lineas]                     INT,
        [Selecciones]                INT,
        [EndDate]                    DATETIME,
        [OpenStakes]                 FLOAT,
        [WonStakes]                  FLOAT,
        [LostStakes]                 FLOAT,
        [CancelledStakes]            FLOAT,
        [OpenBonusStakes]            FLOAT,
        [WonBonusStakes]             FLOAT,
        [LostBonusStakes]            FLOAT,
        [CancelledBonusStakes]       FLOAT,
        [WonAmount]                  FLOAT,
        [CancelledAmount]            FLOAT
    );

    -- =====================================================================
    -- 3. INSERCIÓN DE DATOS PRINCIPALES (TRANSACCIONES Y APUESTAS)
    -- =====================================================================
    INSERT INTO @TempTransactions
    SELECT 
        -- Columnas de Cabecera (tc)
        tc.[IdTicket],
        tc.[IdSistema],
        tc.[CustBetId],
        tc.[NodoRootId],
        tc.[BetSlipId],
        tc.[LegNumber],
        tc.[PartNumber],
        tc.[ContactoSistemaId],
        tc.[ContactoNodoId],
        tc.[ContactoCdrId],
        tc.[Username],
        tc.[PartnerDynId],
        tc.[Pais],
        tc.[Zona Horaria],
        tc.[Hora Inicio Jornada Negocio],
        tc.[MultiplicadorInicial],
        tc.[MultiplicadorResolucion],
        
        -- Cálculo de Status (3000: Abierta, 3001: Ganadora, 3002: Perdedora, 3003: Cancelada)
        CASE 
            WHEN tps.[WonStakes] <> 0       THEN 3001 
            WHEN tps.[LostStakes] <> 0      THEN 3002 
            WHEN tps.[CancelledStakes] <> 0 THEN 3003 
            ELSE 3000 
        END AS [StatusPronostico],
        
        tc.[Lineas],
        tc.[Selecciones],
        @startdate AS [EndDate],

        -- Cálculo de Stakes (Divididos entre selecciones)
        ROUND((tps.[OpenStakes]      / tc.[Selecciones]), 3) AS [OpenStakes],
        ROUND((tps.[WonStakes]       / tc.[Selecciones]), 3) AS [WonStakes],
        ROUND((tps.[LostStakes]      / tc.[Selecciones]), 3) AS [LostStakes],
        ROUND((tps.[CancelledStakes] / tc.[Selecciones]), 3) AS [CancelledStakes],
        
        -- Cálculo de Bonus Stakes (Divididos entre selecciones)
        ROUND((tps.[OpenBonusStakes]      / tc.[Selecciones]), 3) AS [OpenBonusStakes],
        ROUND((tps.[WonBonusStakes]       / tc.[Selecciones]), 3) AS [WonBonusStakes],
        ROUND((tps.[LostBonusStakes]      / tc.[Selecciones]), 3) AS [LostBonusStakes],
        ROUND((tps.[CancelledBonusStakes] / tc.[Selecciones]), 3) AS [CancelledBonusStakes],

        -- Cálculo de Montos (WonAmount tiene lógica especial si hay 1 selección)
        CASE 
            WHEN tc.[Selecciones] >= 1 THEN ROUND((tps.[WonAmount] / tc.[Selecciones]), 3)
            ELSE tps.[WonAmount] 
        END AS [WonAmount],
        
        (tps.[CancelledAmount] / CAST(tc.[Selecciones] AS BIGINT)) AS [CancelledAmount]

    FROM 
    -- Subconsulta de Transacciones Agregadas (tps)
    (
        SELECT 
            tps.[BetId],
            tps.[IdSistema],
            SUM([OpenStakes])      *  1.0 AS [OpenStakes],
            SUM([WonStakes])       *  1.0 AS [WonStakes],
            SUM([LostStakes])      *  1.0 AS [LostStakes],
            SUM([CancelledStakes]) *  1.0 AS [CancelledStakes],
            SUM([WonAmount])       * -1.0 AS [WonAmount],
            SUM([CancelledAmount]) * -1.0 AS [CancelledAmount],
            SUM([OpenBonusStakes])      * 1.0 AS [OpenBonusStakes],
            SUM([LostBonusStakes])      * 1.0 AS [LostBonusStakes],
            SUM([WonBonusStakes])       * 1.0 AS [WonBonusStakes],
            SUM([CancelledBonusStakes]) * 1.0 AS [CancelledBonusStakes]
        FROM [stg].[TransaccionesPlaytechMexico] tps WITH(NOLOCK)
        WHERE tps.[DiaHoraCreacionTransaccion] >= @n_startdate
          AND tps.[DiaHoraCreacionTransaccion] <  @n_enddate
        GROUP BY tps.[BetId], tps.[IdSistema]
    ) tps

    -- Join con Cabecera de Tickets (tc)
    JOIN [stg].[TicketsCabeceraPataPlaytechMexico] tc WITH(NOLOCK) 
      ON tps.[IdSistema] = tc.[IdSistema] 
     AND tps.[BetId]     = tc.[IdTicket]

    -- Cross Apply para calcular multiplicadores y legs (mtf)
    CROSS APPLY 
    (
        SELECT 
            SUM(mt.[MultiplicadorResolucion]) AS [TotalMultiplicadorResolucion],
            SUM(CASE WHEN mt.[MultiplicadorResolucion] > 0.0 THEN 1 ELSE 0 END) AS [TotalLegsMultiplicador],
            COUNT(*) AS [TotalLegs]
        FROM [stg].[TicketsCabeceraPataPlaytechMexico] mt WITH(NOLOCK)
        WHERE mt.[IdSistema] = tc.[IdSistema]
          AND mt.[IdTicket]  = tc.[IdTicket]
    ) mtf
    OPTION (RECOMPILE);


    -- =====================================================================
    -- 4. AUDITORÍA Y CONTROL: RESUMEN DE DESCUADRES
    -- =====================================================================
    IF OBJECT_ID(N'aux.Temp_Datos_Playtech_Tickets_Descuadres', N'U') IS NOT NULL
    BEGIN
        DECLARE @TICKETS_TRANSACCIONES_PLAYTECH TABLE (BetId BIGINT);
        DECLARE @TICKETS_CABECERA_PATA_PLAYTECH TABLE ([IdTicket] BIGINT);

        -- Llenar tabla de transacciones
        INSERT INTO @TICKETS_TRANSACCIONES_PLAYTECH
        SELECT tps.[BetId]
        FROM [stg].[TransaccionesPlaytechMexico] tps WITH(NOLOCK)
        WHERE tps.[DiaHoraCreacionTransaccion] >= @n_startdate
          AND tps.[DiaHoraCreacionTransaccion] <  @n_enddate;

        -- Llenar tabla de cabeceras (solo IdSistema = 13)
        INSERT INTO @TICKETS_CABECERA_PATA_PLAYTECH
        SELECT tc.[IdTicket]
        FROM [stg].[TicketsCabeceraPataPlaytechMexico] tc WITH(NOLOCK)
        INNER JOIN @TICKETS_TRANSACCIONES_PLAYTECH b 
           ON b.BetId = tc.[IdTicket] AND tc.IdSistema = 13;

        -- Insertar resumen en tabla de auditoría
        INSERT INTO [aux].[Temp_Datos_Playtech_Tickets_Descuadres] (
            [Dia_Hora], [NUM_TICKET_CABECERA_PATA], [NUM_TICKET_TRANSACCIONES], [NUM_TICKET_TRASANCCIONES_SIN_PATA]
        )
        SELECT 
            @n_enddate AS [Dia_Hora],
            SUM(NUM_TICKET_CABECERA_PATA)          AS NUM_TICKET_CABECERA_PATA,
            SUM(NUM_TICKET_TRANSACCIONES)          AS NUM_TICKET_TRANSACCIONES,
            SUM(NUM_TICKET_TRASANCCIONES_SIN_PATA) AS NUM_TICKET_TRASANCCIONES_SIN_PATA
        FROM 
        (
            -- Tickets que están en ambas tablas
            SELECT 
                COUNT(DISTINCT tc.[IdTicket]) AS NUM_TICKET_CABECERA_PATA,
                NULL AS NUM_TICKET_TRANSACCIONES,
                NULL AS NUM_TICKET_TRASANCCIONES_SIN_PATA
            FROM @TICKETS_CABECERA_PATA_PLAYTECH tc
            WHERE tc.[IdTicket] IN (SELECT tps.[BetId] FROM @TICKETS_TRANSACCIONES_PLAYTECH tps)

            UNION ALL

            -- Total de transacciones
            SELECT 
                NULL AS NUM_TICKET_CABECERA_PATA,
                COUNT(DISTINCT tps.[BetId]) AS NUM_TICKET_TRANSACCIONES,
                NULL AS NUM_TICKET_TRASANCCIONES_SIN_PATA
            FROM @TICKETS_TRANSACCIONES_PLAYTECH tps

            UNION ALL

            -- Transacciones SIN cabecera pata (Descuadre)
            SELECT 
                NULL AS NUM_TICKET_CABECERA_PATA,
                NULL AS NUM_TICKET_TRANSACCIONES,
                COUNT(DISTINCT tps.[BetId]) AS NUM_TICKET_TRASANCCIONES_SIN_PATA
            FROM @TICKETS_TRANSACCIONES_PLAYTECH tps
            WHERE tps.[BetId] NOT IN (SELECT [IdTicket] FROM @TICKETS_CABECERA_PATA_PLAYTECH)
        ) A;
    END


    -- =====================================================================
    -- 5. AUDITORÍA Y CONTROL: DETALLE DE DESCUADRES
    -- =====================================================================
    IF OBJECT_ID(N'aux.Temp_Datos_Playtech_Tickets_Descuadres_Detalle', N'U') IS NOT NULL
    BEGIN
        INSERT INTO [aux].[Temp_Datos_Playtech_Tickets_Descuadres_Detalle] (
            [DiaHoraCreacionTransaccion], [BetId]
        )
        SELECT 
            tps.[DiaHoraCreacionTransaccion],
            tps.[BetId]
        FROM [stg].[TransaccionesPlaytechMexico] tps WITH(NOLOCK)
        WHERE tps.[DiaHoraCreacionTransaccion] >= @n_startdate
          AND tps.[DiaHoraCreacionTransaccion] <  @n_enddate
          AND tps.[BetId] NOT IN (
              SELECT [IdTicket] 
              FROM [stg].[TicketsCabeceraPataPlaytechMexico] tc WITH(NOLOCK)
          );
    END


    -- =====================================================================
    -- 6. SALIDA FINAL
    -- =====================================================================
    SELECT * FROM @TempTransactions;

    RETURN;
END