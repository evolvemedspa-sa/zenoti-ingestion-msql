/* ============================================================================
   GA4 Transaction Complete - schema for the Python ingestion app.

   Mirrors the table the C# implementation wrote to, with two deliberate
   additions (see README "Schema" section):

     1. EventCount  - the C# code requested the eventCount metric from the GA4
                      API on every page and then discarded it. It is now stored.
     2. LoadedAtUtc - lineage: when the row was last written by the pipeline.

   If your GA4TransactionComplete table already exists with only the original
   seven columns, apply the ALTER block at the bottom of this file instead of
   the CREATE, or set GA4_METRICS="" to stop emitting EventCount.
   ============================================================================ */

IF OBJECT_ID(N'dbo.GA4TransactionComplete', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.GA4TransactionComplete
    (
        TransactionID    NVARCHAR(255) NULL,
        ServiceLine      NVARCHAR(255) NULL,
        SessionSource    NVARCHAR(255) NULL,
        SessionMedium    NVARCHAR(255) NULL,
        SessionCampaign  NVARCHAR(255) NULL,
        SessionAdContent NVARCHAR(255) NULL,
        SessionDate      DATE          NULL,
        EventCount       INT           NULL,
        LoadedAtUtc      DATETIME2(3)  NOT NULL CONSTRAINT DF_GA4TransactionComplete_LoadedAtUtc DEFAULT SYSUTCDATETIME()
    );
END
GO

/* ----------------------------------------------------------------------------
   The MERGE statement in ga4_ingest/sql_sink.py joins on
   (TransactionID, SessionDate). A unique index on those columns is what makes
   the MERGE both correct and fast - without it SQL Server scans the target for
   every source row.

   It is filtered because SQL Server treats NULLs as equal in a unique index, so
   an unfiltered index would permit only one all-NULL-key row in the table.
   ---------------------------------------------------------------------------- */
IF NOT EXISTS (SELECT 1 FROM sys.indexes
               WHERE name = N'UX_GA4TransactionComplete_Key'
                 AND object_id = OBJECT_ID(N'dbo.GA4TransactionComplete'))
BEGIN
    CREATE UNIQUE INDEX UX_GA4TransactionComplete_Key
        ON dbo.GA4TransactionComplete (TransactionID, SessionDate)
        WHERE TransactionID IS NOT NULL AND SessionDate IS NOT NULL;
END
GO

/* ----------------------------------------------------------------------------
   Staging table.

   Every run writes its batches here tagged with a RunId, then issues a single
   MERGE into the target and deletes its own RunId rows. This is what makes the
   pipeline idempotent: re-running a window, or two runs overlapping, converges
   on the same row set instead of appending duplicates.

   It is also why a partially failed batch is harmless - the rows already staged
   are simply re-staged on retry and the MERGE collapses them.
   ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'dbo.GA4TransactionComplete_Stage', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.GA4TransactionComplete_Stage
    (
        RunId            VARCHAR(64)   NOT NULL,
        TransactionID    NVARCHAR(255) NULL,
        ServiceLine      NVARCHAR(255) NULL,
        SessionSource    NVARCHAR(255) NULL,
        SessionMedium    NVARCHAR(255) NULL,
        SessionCampaign  NVARCHAR(255) NULL,
        SessionAdContent NVARCHAR(255) NULL,
        SessionDate      DATE          NULL,
        EventCount       INT           NULL,
        StagedAtUtc      DATETIME2(3)  NOT NULL CONSTRAINT DF_GA4TransactionComplete_Stage_StagedAtUtc DEFAULT SYSUTCDATETIME()
    );

    CREATE CLUSTERED INDEX IX_GA4TransactionComplete_Stage_RunId
        ON dbo.GA4TransactionComplete_Stage (RunId);
END
GO

/* ----------------------------------------------------------------------------
   Upgrade path for an existing seven-column table.
   Run this INSTEAD of the CREATE above if dbo.GA4TransactionComplete exists.
   ---------------------------------------------------------------------------- */

-- IF NOT EXISTS (SELECT 1 FROM sys.columns
--                WHERE object_id = OBJECT_ID(N'dbo.GA4TransactionComplete')
--                  AND name = N'EventCount')
--     ALTER TABLE dbo.GA4TransactionComplete ADD EventCount INT NULL;
-- GO
--
-- IF NOT EXISTS (SELECT 1 FROM sys.columns
--                WHERE object_id = OBJECT_ID(N'dbo.GA4TransactionComplete')
--                  AND name = N'LoadedAtUtc')
--     ALTER TABLE dbo.GA4TransactionComplete
--         ADD LoadedAtUtc DATETIME2(3) NOT NULL
--             CONSTRAINT DF_GA4TransactionComplete_LoadedAtUtc DEFAULT SYSUTCDATETIME();
-- GO

/* ----------------------------------------------------------------------------
   Optional: reclaim staging rows orphaned by a crashed run.

   The pipeline deletes its own RunId rows at the end of every run, including on
   failure. This is only needed if a process was killed mid-run (for example a
   scale-in during a long backfill).

   DELETE FROM dbo.GA4TransactionComplete_Stage
    WHERE StagedAtUtc < DATEADD(DAY, -7, SYSUTCDATETIME());
   ---------------------------------------------------------------------------- */
