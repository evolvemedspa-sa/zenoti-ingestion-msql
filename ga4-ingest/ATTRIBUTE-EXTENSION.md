# Extending the pipeline: additional GA4 attributes

This document lists every attribute worth adding to the GA4 → Azure SQL load, with the
exact configuration and DDL change for each. It is written against Google's
[API dimensions and metrics](API%20dimensions%20and%20metrics.txt) catalogue, which is the
authoritative list of what the Analytics Data API can return — every dimension name below
is taken from it verbatim.

Two things to know before reading further:

- **Field selection is configuration, not code.** Which GA4 fields are pulled, and what SQL
  columns they land in, is driven entirely by `GA4_DIMENSIONS`, `GA4_METRICS` and
  `GA4_COLUMN_MAP`. Adding an attribute needs no Python change — only env values and a
  matching column in SQL.
- **First name / last name cannot come from this API.** See [§7](#7-first-name--last-name).
  That section is the only one that requires a decision beyond "add the column".

---

## 1. Current state

The pipeline pulls seven dimensions plus one metric:

| GA4 field | SQL column | Type |
|---|---|---|
| `customEvent:transaction_id` | `TransactionID` | `NVARCHAR(255)` |
| `customEvent:service_line` | `ServiceLine` | `NVARCHAR(255)` |
| `sessionSource` | `SessionSource` | `NVARCHAR(255)` |
| `sessionMedium` | `SessionMedium` | `NVARCHAR(255)` |
| `sessionManualCampaignName` | `SessionCampaign` | `NVARCHAR(255)` |
| `sessionManualAdContent` | `SessionAdContent` | `NVARCHAR(255)` |
| `date` | `SessionDate` | `DATE` |
| `eventCount` | `EventCount` | `INT` |

The MERGE business key is `GA4_KEY_COLUMNS = TransactionID,SessionDate`.

These defaults deliberately reproduce the field set the original C# app requested, and two
tests pin them (`test_defaults_reproduce_the_csharp_field_set`,
`test_column_map_defaults_cover_every_default_field`). Everything in this document is
therefore **opt-in via environment variables** — the defaults stay as they are.

---

## 2. Finding: the campaign columns are utm-only, the source columns are not

> **Correction, measured on this property's data.** The prediction below — that Google Ads
> auto-tagged sessions arrive with a populated source and medium but a `(not set)` campaign —
> did not hold. The measured `(not set)` rate for `SessionCampaign` on `cpc` traffic was
> **1.0%**. So on this data the manual/general pairing is *not* currently losing campaign
> attribution, and Tier 2 is an improvement in *coverage* (channel group, all campaign types)
> rather than a repair of a known hole.
>
> The mechanism described here is real — `sessionManualCampaignName` genuinely is
> utm-only and `sessionCampaignName` genuinely is not — but the two evidently agree on
> essentially all of this traffic, which most likely means the Google Ads account is
> sending `utm_*` alongside `gclid`. The query below is still the way to check any *other*
> window, property, or traffic source before assuming the same.

This is the most likely reason the existing data reads as incomplete, and it is worth
fixing before adding anything else.

The pipeline pairs `sessionSource` and `sessionMedium` — the **general** source and medium —
with `sessionManualCampaignName` and `sessionManualAdContent`, which are **utm-only**:

> `sessionManualCampaignName` — *The manual Campaign Name that led to the session. Populated
> by `utm_campaign` URL parameter.*
>
> `sessionCampaignName` — *The marketing campaign name for a session. Includes Google Ads
> Campaigns, Manual Campaigns, & other Campaigns.*

So for any session that arrived through a Google Ads auto-tagged link — `gclid` in the URL,
no `utm_*` parameters — the source and medium populate correctly while the campaign and ad
content come back as `(not set)`. The same applies to email or social traffic that carries
no utm tags but is still attributed.

**Adding `utm_term` and friends does not fix this.** The fix is to pull the general campaign
dimensions alongside the manual ones, so the two can be compared.

**How to confirm it**, before changing anything — pull a representative day with both pairs
mapped and count how often they disagree:

```sql
SELECT
    COUNT(*)                                                   AS rows_total,
    SUM(CASE WHEN SessionCampaign = '(not set)' THEN 1 ELSE 0 END) AS manual_missing,
    SUM(CASE WHEN SessionCampaignAll IS NOT NULL
              AND SessionCampaignAll <> '(not set)'
              AND (SessionCampaign IS NULL OR SessionCampaign = '(not set)')
             THEN 1 ELSE 0 END)                                AS recovered_by_general
FROM dbo.GA4TransactionComplete;
```

A high `recovered_by_general` means the manual-only columns were under-reporting, and
Tier 2 below is the fix.

---

## 3. Finding: adding dimensions changes the grain (the old SQL error 8672 story)

> **This section is superseded.** It was written against an older `build_merge_sql` that
> de-duplicated its source with `SELECT DISTINCT` over the whole column list while joining on
> only `(TransactionID, SessionDate)`. That is no longer what the code does: the merge now
> **ranks rows per key and emits exactly one**, summing metrics across all of them
> (`ROW_NUMBER() OVER (PARTITION BY <key> ORDER BY ...)` plus `SUM() OVER`). A key that appears
> several times in staging therefore cannot produce error 8672 — it is collapsed before the
> `MERGE` sees it.
>
> What remains true, and is the part worth keeping: **more dimensions means a finer grain**, so
> a booking that spans several sessions arrives as several staged rows instead of one. The merge
> picks one of them — preferring the row whose campaign value is not a `(not set)` placeholder —
> and sums the metrics. The consequences are:
>
> * The pre-flight duplicate-key check below is now a *diagnostic*, not a blocker. Duplicates are
>   expected and handled.
> * Which row wins is deterministic but not arbitrary-by-accident: re-running a window always
>   picks the same one, so the load stays idempotent.
> * **The row count of a window does not change when you add dimensions** — but the *values* of
>   the collapsed row can, because the winner is now chosen from a larger candidate set. That is
>   the thing to verify (see README, "Two tables from one run"), not 8672.
>
> The recommended way to add any of this is now the second table (`sql/002`), which leaves the
> live table's field set untouched.

Worth understanding before you add a single column.

`build_merge_sql` de-duplicates its source with `SELECT DISTINCT` over the **whole** column
list, but joins on only `(TransactionID, SessionDate)`:

```sql
MERGE dbo.GA4TransactionComplete WITH (HOLDLOCK) AS t
USING (SELECT DISTINCT <all columns> FROM dbo.GA4TransactionComplete_Stage WHERE RunId = ?) AS s
  ON t.[TransactionID] = s.[TransactionID] AND t.[SessionDate] = s.[SessionDate]
...
```

`SELECT DISTINCT` removes rows that are **identical**. It does not collapse two rows that
differ in one column but share the business key. If staging holds:

| TransactionID | SessionDate | SessionCampaign |
|---|---|---|
| T1 | 2026-01-09 | spring |
| T1 | 2026-01-09 | summer |

…then both survive `DISTINCT`, both match the same target row, and SQL Server raises:

> **Msg 8672** — The MERGE statement attempted to UPDATE or DELETE the same row more than
> once. This happens when a target row matches more than one source row.

That is precisely the failure the `DISTINCT` was added to prevent — it just only covers the
exact-duplicate case.

**Why more dimensions makes this likelier.** GA4 returns one row per *distinct combination*
of the requested dimensions. At the current grain, a transaction's session attributes are
usually stable, so the key rarely collides. Add `sessionManualTerm`, `sessionManualCampaignId`
and the rest, and the same transaction can legitimately appear several times over — one row
per campaign/term/content combination — all sharing `(TransactionID, SessionDate)`.

**Pre-flight check.** Run this against a dry run's export CSV, or against the staging table
mid-run, before enabling a real load with new dimensions:

```sql
SELECT TransactionID, SessionDate, COUNT(*) AS n
FROM dbo.GA4TransactionComplete_Stage
GROUP BY TransactionID, SessionDate
HAVING COUNT(*) > 1;
```

Any rows returned mean the MERGE will fail. Two remedies:

1. **Widen the key.** Add the new dimensions to `GA4_KEY_COLUMNS` and rebuild the unique
   index to match. This makes the grain explicit — one row per transaction × campaign ×
   term — and is immune to 8672. It changes what "the same row" means, so a re-run will
   update more rows rather than fewer.
2. **Collapse to the existing grain.** Keep the key and aggregate the new columns in the
   source query (e.g. `MAX()` per key) so exactly one row per key reaches the MERGE. This
   keeps the current semantics but loses the detail you just added.

This document assumes **option 1 is not taken and the key stays as it is** — so treat the
pre-flight check as mandatory before the first real load with new dimensions.

---

## 4. Attribute catalogue

Four tiers. Tier 1 is the direct answer to the UTM request; Tier 2 fixes §2; Tier 3 is
acquisition context; Tier 4 is metrics.

Note the **scope** column. A dimension's scope determines what it describes, and the
un-prefixed forms are key-event-scoped — they refer to the event that *led to* the key
event, and return `(not set)` unless *Transaction Complete* is registered as a key event in
GA4 admin. The `session`-prefixed forms have no such prerequisite.

### Tier 1 — completes the UTM set

All session-scoped. These are the straight `utm_*` mappings that are missing today.

| GA4 dimension | Source parameter | Proposed column | API name valid? |
|---|---|---|---|
| `sessionManualSource` | `utm_source` | `SessionManualSource` | standard |
| `sessionManualMedium` | `utm_medium` | `SessionManualMedium` | standard |
| `sessionManualTerm` | `utm_term` | `SessionTerm` | standard |
| `sessionManualCampaignId` | `utm_id` | `SessionCampaignId` | standard |
| `sessionManualSourcePlatform` | `utm_source_platform` | `SessionSourcePlatform` | standard |
| `sessionManualCreativeFormat` | `utm_creative_format` | `SessionCreativeFormat` | standard |
| `sessionManualMarketingTactic` | `utm_marketing_tactic` | `SessionMarketingTactic` | standard |

`sessionManualSource` / `sessionManualMedium` duplicate information already in
`SessionSource` / `SessionMedium`, but keeping both is deliberate: they let you *see* where
the general and utm values diverge, which is the §2 diagnostic. If you would rather not
carry both, drop these two and keep Tier 2's general pair instead.

`sessionManualCreativeFormat` and `sessionManualMarketingTactic` are the least commonly
populated of the set — they require the site to send `utm_creative_format` and
`utm_marketing_tactic`, which most campaigns do not. Expect `(not set)`.

### Tier 2 — fixes the manual/auto-tagged gap (§2)

| GA4 dimension | Proposed column | Why |
|---|---|---|
| `sessionCampaignName` | `SessionCampaignAll` | **The important one.** Campaign for *all* campaign types, including Google Ads |
| `sessionCampaignId` | `SessionCampaignIdAll` | Campaign id across all types |
| `sessionSourcePlatform` | `SessionSourcePlatformAll` | The general source platform |
| `sessionDefaultChannelGroup` | `SessionChannelGroup` | `Paid Search`, `Organic Search`, `Email`, … — the grouping you actually report on |
| `sessionSourceMedium` | `SessionSourceMedium` | Pre-joined `source / medium`; matches what GA4's own UI shows |

`sessionDefaultChannelGroup` is usually more useful than raw source/medium for reporting,
because it normalises the many spellings of the same channel into one of eleven fixed
values.

### Tier 3 — first-touch acquisition

Describes how the user was *originally* acquired, independent of the converting session.
Useful for lifetime-value and cohort work; not needed for attribution.

| GA4 dimension | Proposed column | Notes |
|---|---|---|
| `firstUserSource` | `FirstUserSource` | General first source |
| `firstUserMedium` | `FirstUserMedium` | |
| `firstUserCampaignName` | `FirstUserCampaignAll` | All campaign types |
| `firstUserManualSource` | `FirstUserSourceUtm` | utm-only |
| `firstUserManualCampaignName` | `FirstUserCampaignUtm` | utm-only |
| `firstUserManualTerm` | `FirstUserTerm` | utm-only |
| `firstUserDefaultChannelGroup` | `FirstUserChannelGroup` | |
| `firstSessionDate` | `FirstSessionDate` | `DATE` — **needs the code fix in §8** |

`firstSessionDate` is a date dimension formatted `YYYYMMDD`. The pipeline normalises only
the dimension literally named `date`, so without the §8 change it lands as the raw string
`20250131` rather than a `DATE`.

### Tier 4 — metrics

| GA4 metric | Proposed column | Caveat |
|---|---|---|
| `sessions` | `Sessions` | Count of sessions, not of transactions |
| `engagedSessions` | `EngagedSessions` | |
| `keyEvents` | `KeyEvents` | |
| `totalUsers` | `TotalUsers` | Distinct users |

Metrics are already aggregated per dimension combination, so at transaction grain these
read as "how many sessions did the user who made this transaction have". That is meaningful
or nonsense depending on your question — decide before adding. Note `GA4_METRICS` currently
holds `eventCount`; adding to it means adding to that list, not replacing it.

---

## 5. Operational consequences

**The nine-dimension cap splits the fetch into several requests.** GA4 accepts at most nine
dimensions per report, and dimensions named in a `dimensionFilter` count toward that — the
`eventName` filter this pipeline always sends is one of the nine. Seven primary dimensions plus
`sessionDefaultChannelGroup` is eight, so with the filter that is nine: exactly the ceiling. Every
attribute past it costs another request.

`Settings.request_groups` does that arithmetic from the configured fields. It repeats the business
key in every request, chunks the remaining dimensions six at a time (nine, less the filter, less
the two key fields), and the pipeline fetches them all for a partition and rejoins them on
`(TransactionID, SessionDate)` before either table sees a row. So Tier 1 alone is fourteen
dimensions and **two** requests per partition, and the whole of §4 — twenty extended dimensions —
is five. Runtime and quota scale with it, which is what matters on a long backfill. The count is
logged at run start as `ga4_requests_per_partition`.

One consequence in the other direction: because the 250,000-row ceiling is *per request*, splitting
raises a partition's effective ceiling rather than lowering it.

**Row count grows multiplicatively, not additively.** GA4 returns one row per distinct
combination of the requested dimensions. Going from 7 to 14 dimensions can increase the
result set several-fold for the same window — more rows fetched, more staged, more CSV. The
250,000-row limit is per request, so a day's data is unlikely to hit it, but a long
backfill's runtime will grow.

**`EventCount` changes meaning.** It is `eventCount` *for that dimension combination*, not
for the transaction. At a finer grain the same transaction's events are split across more
rows, so any downstream `SUM(EventCount)` grouped by transaction stays correct while a
`COUNT(*)` does not.

**`NVARCHAR(255)` may be too narrow.** `utm_term` and `utm_content` can carry long keyword
strings. Exceeding the column width raises *String or binary data would be truncated*
(error 8152) on insert. The DDL below uses `NVARCHAR(512)` for the term and creative
columns.

**Date-shaped dimensions that are not `date`.** `dateHour` (`YYYYMMDDHH`), `dateHourMinute`
(`YYYYMMDDHHMM`), `yearMonth` and `yearWeek` are all non-ISO formats. `normalise_ga4_date`
passes anything that is not exactly 8 digits straight through, so these land verbatim. Map
them to `NVARCHAR`, not to a date type.

---

## 6. Exact changes

### 6.0 Recommended: the second table, not an ALTER

**Do this instead of 6.1 unless you have a reason not to.** `dbo.GA4TransactionComplete` is live
and other things read it; `sql/002_create_ga4_transaction_complete_extended.sql` creates a
**second** table carrying the same bookings widened with every attribute you configure. Both
tables are written by the same run from **one fetch**, and the primary table keeps exactly
the field set it has today.

The whole change is three environment variables and one DDL script — no edit to `GA4_DIMENSIONS`,
`GA4_METRICS` or `GA4_COLUMN_MAP`, so nothing that reads the existing config is disturbed:

```dotenv
GA4_EXTENDED_DIMENSIONS=sessionDefaultChannelGroup,sessionCampaignName,sessionSourceMedium,firstUserDefaultChannelGroup,firstSessionDate
GA4_EXTENDED_METRICS=sessions
GA4_EXTENDED_COLUMN_MAP={"sessionDefaultChannelGroup":"SessionChannelGroup","sessionCampaignName":"SessionCampaignAll","sessionSourceMedium":"SessionSourceMedium","firstUserDefaultChannelGroup":"FirstUserChannelGroup","firstSessionDate":"FirstSessionDate","sessions":"Sessions"}
```

That is twelve dimensions with the seven primary ones, which is past GA4's nine-dimension ceiling
— so it is fetched as **two** requests per partition and rejoined on
`(TransactionID, SessionDate)`. Adding only `sessionDefaultChannelGroup` keeps it to one request.
The count appears in the run log as `ga4_requests_per_partition`; see §5.

The extended column names in this document's catalogue (Tier 1–4) are exactly what `sql/002`
already declares, so the table below and the config above line up. See the README section
[Two tables from one run](README.md#two-tables-from-one-run) for the full picture, the one
trade-off, and the verification steps.

**Choose 6.1 instead only if** you actively want the extra columns on the live table — for
example because an existing report should start seeing them — and you accept altering a table
other consumers read.

### 6.1 DDL — altering the live table

**Apply the DDL first.** If the config is changed before the columns exist, the run fails
on insert. With the `verify_schema` hardening in §8 it fails at startup instead, naming the
missing column — but the order still matters.

Run against the target database. Both tables need the columns — the staging table is
inserted into first, so a column missing there fails before the target is ever touched.

```sql
/* ---------------------------------------------------------------
   Tier 1 - UTM set.  Target table.
   --------------------------------------------------------------- */
ALTER TABLE dbo.GA4TransactionComplete ADD
    SessionManualSource       NVARCHAR(255) NULL,
    SessionManualMedium       NVARCHAR(255) NULL,
    SessionTerm               NVARCHAR(512) NULL,
    SessionCampaignId         NVARCHAR(255) NULL,
    SessionSourcePlatform     NVARCHAR(255) NULL,
    SessionCreativeFormat     NVARCHAR(512) NULL,
    SessionMarketingTactic    NVARCHAR(255) NULL;
GO

/* ---------------------------------------------------------------
   Tier 2 - attribution quality.
   --------------------------------------------------------------- */
ALTER TABLE dbo.GA4TransactionComplete ADD
    SessionCampaignAll        NVARCHAR(255) NULL,
    SessionCampaignIdAll      NVARCHAR(255) NULL,
    SessionSourcePlatformAll  NVARCHAR(255) NULL,
    SessionChannelGroup       NVARCHAR(255) NULL,
    SessionSourceMedium       NVARCHAR(512) NULL;
GO

/* ---------------------------------------------------------------
   Tier 3 - first touch.
   --------------------------------------------------------------- */
ALTER TABLE dbo.GA4TransactionComplete ADD
    FirstUserSource           NVARCHAR(255) NULL,
    FirstUserMedium           NVARCHAR(255) NULL,
    FirstUserCampaignAll      NVARCHAR(255) NULL,
    FirstUserSourceUtm        NVARCHAR(255) NULL,
    FirstUserCampaignUtm      NVARCHAR(255) NULL,
    FirstUserTerm             NVARCHAR(512) NULL,
    FirstUserChannelGroup     NVARCHAR(255) NULL,
    FirstSessionDate          DATE          NULL;
GO

/* ---------------------------------------------------------------
   Tier 4 - metrics.
   --------------------------------------------------------------- */
ALTER TABLE dbo.GA4TransactionComplete ADD
    Sessions                  INT NULL,
    EngagedSessions           INT NULL,
    KeyEvents                 INT NULL,
    TotalUsers                INT NULL;
GO

/* ---------------------------------------------------------------
   The staging table must mirror every column you enable, exactly
   as above but with the _Stage suffix and no LoadedAtUtc.
   --------------------------------------------------------------- */
ALTER TABLE dbo.GA4TransactionComplete_Stage ADD
    SessionManualSource       NVARCHAR(255) NULL,
    SessionManualMedium       NVARCHAR(255) NULL,
    SessionTerm               NVARCHAR(512) NULL,
    SessionCampaignId         NVARCHAR(255) NULL,
    SessionSourcePlatform     NVARCHAR(255) NULL,
    SessionCreativeFormat     NVARCHAR(512) NULL,
    SessionMarketingTactic    NVARCHAR(255) NULL,
    SessionCampaignAll        NVARCHAR(255) NULL,
    SessionCampaignIdAll      NVARCHAR(255) NULL,
    SessionSourcePlatformAll  NVARCHAR(255) NULL,
    SessionChannelGroup       NVARCHAR(255) NULL,
    SessionSourceMedium       NVARCHAR(512) NULL,
    FirstUserSource           NVARCHAR(255) NULL,
    FirstUserMedium           NVARCHAR(255) NULL,
    FirstUserCampaignAll      NVARCHAR(255) NULL,
    FirstUserSourceUtm        NVARCHAR(255) NULL,
    FirstUserCampaignUtm      NVARCHAR(255) NULL,
    FirstUserTerm             NVARCHAR(512) NULL,
    FirstUserChannelGroup     NVARCHAR(255) NULL,
    FirstSessionDate          DATE          NULL,
    Sessions                  INT NULL,
    EngagedSessions           INT NULL,
    KeyEvents                 INT NULL,
    TotalUsers                INT NULL;
GO
```

### 6.2 Configuration

*This is the config for 6.1, the ALTER route. On 6.0's second table these fields go in
`GA4_EXTENDED_DIMENSIONS` / `_METRICS` / `_COLUMN_MAP` instead, and `GA4_DIMENSIONS` is left
alone.*

Order matters in `GA4_DIMENSIONS`: GA4 returns values positionally, and `GA4_COLUMN_MAP`
maps by field name. Keep the existing seven first so the existing columns keep their
positions, then append.

Tier 1 (the direct answer to the UTM request):

```dotenv
GA4_DIMENSIONS=customEvent:transaction_id,customEvent:service_line,sessionSource,sessionMedium,sessionManualCampaignName,sessionManualAdContent,date,sessionManualSource,sessionManualMedium,sessionManualTerm,sessionManualCampaignId,sessionManualSourcePlatform,sessionManualCreativeFormat,sessionManualMarketingTactic

GA4_COLUMN_MAP={"customEvent:transaction_id":"TransactionID","customEvent:service_line":"ServiceLine","sessionSource":"SessionSource","sessionMedium":"SessionMedium","sessionManualCampaignName":"SessionCampaign","sessionManualAdContent":"SessionAdContent","date":"SessionDate","eventCount":"EventCount","sessionManualSource":"SessionManualSource","sessionManualMedium":"SessionManualMedium","sessionManualTerm":"SessionTerm","sessionManualCampaignId":"SessionCampaignId","sessionManualSourcePlatform":"SessionSourcePlatform","sessionManualCreativeFormat":"SessionCreativeFormat","sessionManualMarketingTactic":"SessionMarketingTactic"}

GA4_KEY_COLUMNS=TransactionID,SessionDate
```

Tiers 1–3 (everything except the metrics) as a single pair:

```dotenv
GA4_DIMENSIONS=customEvent:transaction_id,customEvent:service_line,sessionSource,sessionMedium,sessionManualCampaignName,sessionManualAdContent,date,sessionManualSource,sessionManualMedium,sessionManualTerm,sessionManualCampaignId,sessionManualSourcePlatform,sessionManualCreativeFormat,sessionManualMarketingTactic,sessionCampaignName,sessionCampaignId,sessionSourcePlatform,sessionDefaultChannelGroup,sessionSourceMedium,firstUserSource,firstUserMedium,firstUserCampaignName,firstUserManualSource,firstUserManualCampaignName,firstUserManualTerm,firstUserDefaultChannelGroup,firstSessionDate

GA4_METRICS=eventCount,sessions,engagedSessions,keyEvents,totalUsers
```

with `GA4_COLUMN_MAP` extended by the corresponding entries:

```json
{
  "sessionCampaignName": "SessionCampaignAll",
  "sessionCampaignId": "SessionCampaignIdAll",
  "sessionSourcePlatform": "SessionSourcePlatformAll",
  "sessionDefaultChannelGroup": "SessionChannelGroup",
  "sessionSourceMedium": "SessionSourceMedium",
  "firstUserSource": "FirstUserSource",
  "firstUserMedium": "FirstUserMedium",
  "firstUserCampaignName": "FirstUserCampaignAll",
  "firstUserManualSource": "FirstUserSourceUtm",
  "firstUserManualCampaignName": "FirstUserCampaignUtm",
  "firstUserManualTerm": "FirstUserTerm",
  "firstUserDefaultChannelGroup": "FirstUserChannelGroup",
  "firstSessionDate": "FirstSessionDate",
  "sessions": "Sessions",
  "engagedSessions": "EngagedSessions",
  "keyEvents": "KeyEvents",
  "totalUsers": "TotalUsers"
}
```

`GA4_COLUMN_MAP` on one line in `.env` (JSON must not contain raw newlines). Every field in
`GA4_DIMENSIONS` and `GA4_METRICS` needs an entry, and no two fields may map to the same
column — the config layer reports both mistakes at startup.

Either set is well past GA4's nine-dimension ceiling, so the pipeline fetches it as several
requests per partition and rejoins them on `(TransactionID, SessionDate)` — Tier 1 is two
requests, Tiers 1–3 five (§5). Nothing needs configuring for that; it follows from the field
list.

**Do not change `GA4_KEY_COLUMNS`** unless the §3 pre-flight query shows duplicate keys and
you have decided to widen the grain.

---

## 7. First name / last name

**Neither the Analytics Data API nor this pipeline can return them.** Google's dimension
catalogue has no first-name, last-name or full-name dimension, and GA4's terms prohibit
sending PII to Analytics. The closest thing is:

> `signedInWithUserId` — *The string `yes` if the user signed in with the User-ID feature.*

That returns `yes` or `no`. It does not return the User-ID, so it cannot even be used as a
join key.

Four routes exist. Only the last is straightforward, and it is the one I would recommend.

### 7.1 Event-scoped custom dimension

If the site sends the name as an event parameter on the Transaction Complete event — say
`first_name` — and that parameter has been registered as a custom dimension in GA4 admin,
then `customEvent:first_name` becomes a requestable dimension, exactly like the existing
`customEvent:transaction_id` and `customEvent:service_line`.

**Prerequisites:** the site must actually send the parameter, *and* the dimension must be
registered under Admin → Custom definitions. Both are outside this pipeline.

**Failure mode:** if the dimension is not registered, the API request fails outright — it
does not return `(not set)`. You find out immediately, which is at least honest.

**Check whether it is available** before designing around it:

```python
from google.analytics.data_v1beta import BetaAnalyticsDataClient

from ga4_ingest.config import load_settings
from ga4_ingest.secrets import load_service_account_credentials

settings = load_settings()
client = BetaAnalyticsDataClient(credentials=load_service_account_credentials())
metadata = client.get_metadata(name=client.metadata_path(settings.ga4_property_id))

for dimension in metadata.dimensions:
    if dimension.api_name.startswith(("customEvent:", "customUser:", "customItem:")):
        print(f"{dimension.api_name}  |  {dimension.ui_name}")
```

If nothing name-shaped appears, this route is closed for your property.

**Caveat even if it works:** custom dimensions are per-user, and GA4 only reports the value
for users where it was actually set. Coverage will be partial, and because the value is
user-scoped it can be re-attributed across sessions in ways that are hard to reason about.
Sending PII into GA4 is also a policy risk worth confirming with whoever owns your GA4
agreement.

### 7.2 User-scoped custom dimension

`customUser:<parameter_name>` — the same mechanics as 7.1, registered as a User-scoped
rather than Event-scoped custom dimension. Carries the same prerequisites, the same
all-or-nothing failure, and the same PII concern.

### 7.3 BigQuery GA4 export

If the property has a BigQuery export enabled, it holds the raw event stream including
custom parameters that the Data API will not surface, with far better fidelity than the
aggregated Data API. This is the technically strongest route — but it is a second pipeline
against a different source, not an addition to this one.

### 7.4 Join from another system *(recommended)*

Names almost certainly already exist somewhere the business controls — the booking system,
the CRM, a patient/customer table — keyed on the same transaction the pipeline already
captures. `TransactionID` is the natural join key.

This keeps PII out of GA4, works regardless of what the site sends, and gives complete
coverage rather than partial. Concretely: stage the GA4 rows as now, then join to the
source-of-truth table either in the MERGE's source query or in a downstream view.

If you take this route, the pipeline needs **no change at all** — the names are added where
the transaction record already lives. Say the word and I will write the join against
whichever table holds them.

---

## 8. Supporting code changes

Three small changes make the above fail loudly rather than silently. None of them alters the
default field set.

**`verify_schema()` now checks columns, not just tables.** Previously it confirmed the two
tables existed and stopped there, so a dimension added without its column failed later
inside the staging insert as an opaque *Invalid column name* naming nothing. It now diffs
the table's actual columns against the configured ones and fails at startup, naming what is
missing and pointing at the DDL file. This is what makes the "apply the DDL first" ordering
in §6 self-enforcing.

**Date normalisation is generalised.** `_render_row` hardcoded the single dimension named
`date`; it now normalises every dimension in `GA4_DATE_DIMENSIONS` (`date` and
`firstSessionDate`). Without this, `FirstSessionDate` from Tier 3 would land as the string
`20250131` in a `DATE` column.

**The fetch splits when the field set outgrows one request.** GA4 accepts nine dimensions per
report — the `eventName` filter included — and the original seven plus
`sessionDefaultChannelGroup` sits exactly on that ceiling, so anything further cannot be asked
for in the same request. `Settings.request_groups` divides the configured dimensions into
requests GA4 will accept, repeating the business key in each; `pipeline._stitch_groups` fetches
them all for a partition and rejoins the rows on that key before either sink sees one. Metrics
ride the first request only, summed per key onto a single stitched row, so the MERGE's `SUM` sees
what it always saw. A field set that fits takes exactly the path it always did: one request, no
join, rows passing through one for one.

---

## 9. Verification

In order. Step 4 is the one that decides whether the approach is safe.

**If you took the §6.0 route** (the second table) the sequence is in the README, under
[Two tables from one run](README.md#two-tables-from-one-run) — it differs in two ways that
matter: the DDL is `sql/002`, and the drift check replaces the duplicate-key pre-flight
below, because the merge collapses duplicate keys rather than failing on them.

1. **Unit tests.** `pytest` — all green, with new cases covering the column check.
2. **DDL applied.** Run §6.1. Confirm with
   `SELECT name FROM sys.columns WHERE object_id = OBJECT_ID('dbo.GA4TransactionComplete')`.
3. **Dry run with the new fields.** It proves GA4 accepts the new dimension names, and it
   writes no SQL and no checkpoint. An unregistered `customEvent:` dimension fails here
   immediately; the standard dimensions in Tiers 1–3 will not. Check
   `ga4_requests_per_partition` in the log against §5's arithmetic before a long backfill.
   ```bash
   python -m ga4_ingest --start 2026-01-09 --end 2026-01-09 --dry-run
   ```
4. **Drift check — do this before enabling a real load.** Snapshot the target table's rows for
   one window, add the new dimensions, and re-run that window with `GA4_CHECKPOINT_ENABLED=false`.
   Diff the two snapshots. The row *count* will be unchanged (the merge still emits one row per
   key), but the *values* can move, because the merge now picks its winner from a larger set of
   staged rows. Identical is the answer you want; if it is not, decide whether the drift matters
   before going further.
5. **Inspect the dry run's CSV export** in the export container. Check the new columns
   actually carry values — a column of all `(not set)` means the site is not sending that
   `utm_*` parameter, which is a tagging problem, not a pipeline problem. This is also where
   you count how often `SessionCampaignAll` recovers a value that `SessionCampaign` missed
   (§2) — though note the correction at the top of §2: on this property's data that count was
   near zero.
6. **Duplicate keys** (§3) are no longer a blocker — the merge collapses them, preferring the
   row with a real campaign value and summing the metrics. This query is still worth running as
   a *diagnostic*, because a high count means many bookings span several sessions:
   ```sql
   SELECT TransactionID, SessionDate, COUNT(*) AS n
   FROM dbo.GA4TransactionComplete_Stage
   GROUP BY TransactionID, SessionDate
   HAVING COUNT(*) > 1;
   ```
7. **First real load**, then the idempotency check from the README: re-run the identical
   window with `GA4_CHECKPOINT_ENABLED=false` and confirm the row count is unchanged.
