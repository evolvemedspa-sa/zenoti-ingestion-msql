/* ============================================================================
   GA4 Transaction Complete - the extended table.

   The original table (sql/001) is live and must keep working exactly as it does.
   This second table carries the *same rows* widened with every additional GA4
   attribute you configure, and is populated by the same run from the same GA4
   response - one fetch, two tables. Nothing on the original path changes.

   Shape, and why:

     * Same grain, same business key. TransactionID + SessionDate, and the same
       filtered unique index as sql/001. That is what lets the existing MERGE
       builder fold this table correctly, and what makes a re-run converge
       instead of appending.

     * The seven original columns come first, so the primary table's rows are a
       straight projection of this table's columns.

     * The column order below matches the order the pipeline sends them in:
       GA4 returns every dimension before every metric, so the extended
       dimensions sit *ahead* of EventCount. Physical order is cosmetic -
       ga4_ingest/sql_sink.py builds its INSERT and MERGE from column names - but
       a table laid out like the request is far easier to reason about.

   ---------------------------------------------------------------------------
   THIS FILE IS A TEMPLATE. The columns below are the tiers from
   ATTRIBUTE-EXTENSION.md, sections 6.1. Enable only what you configure:

     GA4_EXTENDED_DIMENSIONS / GA4_EXTENDED_METRICS /
     GA4_EXTENDED_COLUMN_MAP

   Add or remove columns here to match. You do not have to be exhaustive: a
   column that is present but unconfigured is simply never written, and a
   configured field with no column fails at startup. SqlSink.verify_schema()
   diffs the configured set against the real table before the first insert, so a
   mismatch names itself rather than surfacing as a truncated insert mid-run.

   Start with the section you actually want - "Minimal" below is a working
   starting point - rather than creating every column up front.
   ============================================================================ */

IF OBJECT_ID(N'dbo.GA4TransactionCompleteExtended', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.GA4TransactionCompleteExtended
    (
        -- The original seven, plus EventCount: identical to sql/001.
        TransactionID              NVARCHAR(255) NULL,
        ServiceLine                NVARCHAR(255) NULL,
        SessionSource              NVARCHAR(255) NULL,
        SessionMedium              NVARCHAR(255) NULL,
        SessionCampaign            NVARCHAR(255) NULL,
        SessionAdContent           NVARCHAR(255) NULL,
        SessionDate                DATE          NULL,

        -- Tier 1: completes the utm_* set (session-scoped).
        SessionManualSource        NVARCHAR(255) NULL,
        SessionManualMedium        NVARCHAR(255) NULL,
        SessionTerm                NVARCHAR(512) NULL,   -- utm_term can be long
        SessionCampaignId          NVARCHAR(255) NULL,
        SessionSourcePlatform      NVARCHAR(255) NULL,
        SessionCreativeFormat      NVARCHAR(512) NULL,
        SessionMarketingTactic     NVARCHAR(255) NULL,

        -- Tier 2: campaign values that cover Google Ads auto-tagged traffic too.
        SessionCampaignAll         NVARCHAR(255) NULL,
        SessionCampaignIdAll       NVARCHAR(255) NULL,
        SessionSourcePlatformAll   NVARCHAR(255) NULL,
        SessionChannelGroup        NVARCHAR(255) NULL,
        SessionSourceMedium        NVARCHAR(512) NULL,

        -- Tier 3: first-touch acquisition, independent of the converting session.
        FirstUserSource            NVARCHAR(255) NULL,
        FirstUserMedium            NVARCHAR(255) NULL,
        FirstUserCampaignAll       NVARCHAR(255) NULL,
        FirstUserSourceUtm         NVARCHAR(255) NULL,
        FirstUserCampaignUtm       NVARCHAR(255) NULL,
        FirstUserTerm              NVARCHAR(512) NULL,
        FirstUserChannelGroup      NVARCHAR(255) NULL,
        FirstSessionDate           DATE          NULL,

        -- The primary table's metric, in its request position (after all dims).
        EventCount                 INT           NULL,

        -- Tier 4: metrics.
        Sessions                   INT           NULL,
        EngagedSessions            INT           NULL,
        KeyEvents                  INT           NULL,
        TotalUsers                 INT           NULL,

        LoadedAtUtc                DATETIME2(3)  NOT NULL CONSTRAINT DF_GA4TransactionCompleteExtended_LoadedAtUtc DEFAULT SYSUTCDATETIME()
    );
END
GO

/* ----------------------------------------------------------------------------
   TransactionID + SessionDate, filtered - the same index sql/001 creates and for
   the same two reasons: the MERGE joins on this pair, and SQL Server treats NULLs
   as equal in a unique index, so an unfiltered one would allow only a single
   all-NULL-key row.

   Keeping this identical to the original table is not a coincidence. Both tables
   hold one row per booking, which is precisely why neither needs a different
   MERGE.
   ---------------------------------------------------------------------------- */
IF NOT EXISTS (SELECT 1 FROM sys.indexes
               WHERE name = N'UX_GA4TransactionCompleteExtended_Key'
                 AND object_id = OBJECT_ID(N'dbo.GA4TransactionCompleteExtended'))
BEGIN
    CREATE UNIQUE INDEX UX_GA4TransactionCompleteExtended_Key
        ON dbo.GA4TransactionCompleteExtended (TransactionID, SessionDate)
        WHERE TransactionID IS NOT NULL AND SessionDate IS NOT NULL;
END
GO

/* ----------------------------------------------------------------------------
   Staging table: same columns, RunId first, no LoadedAtUtc.

   The pipeline inserts here first, so a column missing on this side fails before
   the target is ever touched.
   ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'dbo.GA4TransactionCompleteExtended_Stage', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.GA4TransactionCompleteExtended_Stage
    (
        RunId                      VARCHAR(64)   NOT NULL,

        TransactionID              NVARCHAR(255) NULL,
        ServiceLine                NVARCHAR(255) NULL,
        SessionSource              NVARCHAR(255) NULL,
        SessionMedium              NVARCHAR(255) NULL,
        SessionCampaign            NVARCHAR(255) NULL,
        SessionAdContent           NVARCHAR(255) NULL,
        SessionDate                DATE          NULL,

        SessionManualSource        NVARCHAR(255) NULL,
        SessionManualMedium        NVARCHAR(255) NULL,
        SessionTerm                NVARCHAR(512) NULL,
        SessionCampaignId          NVARCHAR(255) NULL,
        SessionSourcePlatform      NVARCHAR(255) NULL,
        SessionCreativeFormat      NVARCHAR(512) NULL,
        SessionMarketingTactic     NVARCHAR(255) NULL,

        SessionCampaignAll         NVARCHAR(255) NULL,
        SessionCampaignIdAll       NVARCHAR(255) NULL,
        SessionSourcePlatformAll   NVARCHAR(255) NULL,
        SessionChannelGroup        NVARCHAR(255) NULL,
        SessionSourceMedium        NVARCHAR(512) NULL,

        FirstUserSource            NVARCHAR(255) NULL,
        FirstUserMedium            NVARCHAR(255) NULL,
        FirstUserCampaignAll       NVARCHAR(255) NULL,
        FirstUserSourceUtm         NVARCHAR(255) NULL,
        FirstUserCampaignUtm       NVARCHAR(255) NULL,
        FirstUserTerm              NVARCHAR(512) NULL,
        FirstUserChannelGroup      NVARCHAR(255) NULL,
        FirstSessionDate           DATE          NULL,

        EventCount                 INT           NULL,

        Sessions                   INT           NULL,
        EngagedSessions            INT           NULL,
        KeyEvents                  INT           NULL,
        TotalUsers                 INT           NULL,

        StagedAtUtc                DATETIME2(3)  NOT NULL CONSTRAINT DF_GA4TransactionCompleteExtended_Stage_StagedAtUtc DEFAULT SYSUTCDATETIME()
    );

    CREATE CLUSTERED INDEX IX_GA4TransactionCompleteExtended_Stage_RunId
        ON dbo.GA4TransactionCompleteExtended_Stage (RunId);
END
GO

/* ----------------------------------------------------------------------------
   Minimal variant.

   If you would rather not create 24 columns to get started, this is a complete
   working set: channel group and the all-campaign-types names are what make
   Google Ads auto-tagged traffic attributable, and firstSessionDate is the
   anchor any cohort or journey query needs.

       GA4_EXTENDED_DIMENSIONS=sessionDefaultChannelGroup,sessionCampaignName,sessionSourceMedium,firstUserDefaultChannelGroup,firstSessionDate
       GA4_EXTENDED_METRICS=sessions
       GA4_EXTENDED_COLUMN_MAP={"sessionDefaultChannelGroup":"SessionChannelGroup","sessionCampaignName":"SessionCampaignAll","sessionSourceMedium":"SessionSourceMedium","firstUserDefaultChannelGroup":"FirstUserChannelGroup","firstSessionDate":"FirstSessionDate","sessions":"Sessions"}

   ...needs only SessionChannelGroup, SessionCampaignAll, SessionSourceMedium,
   FirstUserChannelGroup, FirstSessionDate and Sessions. Create the table with
   the columns you configure and leave the rest out; this file's full list is the
   superset, not a requirement.

   Note what this set costs at the API. GA4 takes nine dimensions per report and
   the eventName filter is one of them, so with the seven primary dimensions only
   ONE of these fits in the original request; the other four are asked for in a
   second request and the rows are rejoined on (TransactionID, SessionDate).
   Nothing needs configuring for that - it follows from the field list - but a
   wider set means proportionally more GA4 calls per partition. See
   ATTRIBUTE-EXTENSION.md 5.
   ---------------------------------------------------------------------------- */

/* ----------------------------------------------------------------------------
   Optional: reclaim staging rows orphaned by a crashed run. Same rationale as
   sql/001 - the pipeline deletes its own RunId rows even on failure, so this only
   matters if the process was killed mid-run.

   DELETE FROM dbo.GA4TransactionCompleteExtended_Stage
    WHERE StagedAtUtc < DATEADD(DAY, -7, SYSUTCDATETIME());
   ---------------------------------------------------------------------------- */
