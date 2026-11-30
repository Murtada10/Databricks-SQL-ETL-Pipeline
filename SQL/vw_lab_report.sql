-- =========================================================================
-- 1. Staging Tables (Sanitized Schema Reference)
-- =========================================================================
IF OBJECT_ID(N'dbo.Staging_Lab_Requisitions', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Staging_Lab_Requisitions (
        CandidateNID         NVARCHAR(50)  NULL,
        InvestigationID      NVARCHAR(100) NULL,
        InvestigationCode    NVARCHAR(100) NULL,
        InvestigationDate    DATETIME2(0)  NULL,
        RequisitionCode      NVARCHAR(100) NULL,
        PhysicianRequestDate DATETIME2(0)  NULL,
        Sample_ID_Source     NVARCHAR(100) NULL,
        TestStatus           NVARCHAR(100) NULL,
        TestName             NVARCHAR(255) NULL,
        Disease              NVARCHAR(255) NULL
    );
END;
GO

IF OBJECT_ID(N'dbo.Staging_Respiratory_Lab', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Staging_Respiratory_Lab (
        SampleID                NVARCHAR(100) NULL,
        Status                  NVARCHAR(50)  NULL,
        HospitalName            NVARCHAR(255) NULL,
        HospitalNHIC            NVARCHAR(50)  NULL,
        City                    NVARCHAR(100) NULL,
        Region                  NVARCHAR(100) NULL,
        NationalID              NVARCHAR(50)  NULL,
        CreationDate            DATETIME2(0)  NULL,
        ReceivedDate            DATETIME2(0)  NULL,
        CompletionDate          DATETIME2(0)  NULL,
        InfluenzaA_PCR          NVARCHAR(100) NULL,
        InfluenzaB_PCR          NVARCHAR(100) NULL,
        RSV_PCR                 NVARCHAR(100) NULL,
        SARS_CoV2_PCR           NVARCHAR(100) NULL,
        MERS_CoV_PCR            NVARCHAR(100) NULL,
        Parainfluenza_PCR       NVARCHAR(100) NULL,
        Adenovirus_PCR          NVARCHAR(100) NULL,
        Rhinovirus_PCR          NVARCHAR(100) NULL,
        HMPV_PCR                NVARCHAR(100) NULL,
        InfluenzaA_H1N1_PCR     NVARCHAR(100) NULL,
        InfluenzaA_H1N1pdm09_PCR NVARCHAR(100) NULL,
        InfluenzaA_H1N1Seas_PCR NVARCHAR(100) NULL,
        InfluenzaA_H3N2_PCR     NVARCHAR(100) NULL,
        InfluenzaB_Victoria_PCR NVARCHAR(100) NULL,
        InfluenzaB_Yamagata_PCR NVARCHAR(100) NULL,
        SourceFileName          NVARCHAR(260) NULL
    );
END;
GO

-- =========================================================================
-- 2. Unified 1:1 Reporting View (Zero Fan-Out via ROW_NUMBER Deduplication)
-- =========================================================================
CREATE OR ALTER VIEW dbo.vw_Lab_Report AS
WITH RespDeduplicated AS (
    SELECT
        r.*,
        UPPER(REPLACE(REPLACE(LTRIM(RTRIM(CAST(r.NationalID AS NVARCHAR(50)))), '-', ''), ' ', '')) AS CleanNationalID,
        ROW_NUMBER() OVER (
            PARTITION BY UPPER(REPLACE(REPLACE(LTRIM(RTRIM(CAST(r.NationalID AS NVARCHAR(50)))), '-', ''), ' ', ''))
            ORDER BY r.CreationDate DESC, r.SampleID DESC
        ) AS rn
    FROM dbo.Staging_Respiratory_Lab r
    WHERE r.NationalID IS NOT NULL
)
SELECT
    UPPER(REPLACE(REPLACE(LTRIM(RTRIM(CAST(h.CandidateNID AS NVARCHAR(50)))), '-', ''), ' ', '')) AS [National ID],
    h.InvestigationID        AS [Investigation ID],
    h.InvestigationCode      AS [Investigation Code],
    h.InvestigationDate      AS [Investigation Date],
    h.RequisitionCode        AS [Requisition Code],
    h.PhysicianRequestDate   AS [Physician Request Date],
    h.Sample_ID_Source       AS [Sample ID],
    CASE
        WHEN UPPER(LTRIM(RTRIM(h.TestStatus))) IN ('FINAL', 'COMPLETE', 'SUBMITTED', 'REPORTED')
          OR UPPER(LTRIM(RTRIM(r.Status))) IN ('COMPLETED', 'DISPATCHED')
        THEN 'received'
        ELSE 'not received'
    END                      AS [PHL Status],
    h.TestName               AS [Test Name],
    h.Disease                AS [Disease],
    r.SampleID               AS [Resp Sample ID],
    r.Status                 AS [Resp Status],
    r.HospitalName           AS [Hospital Name],
    r.HospitalNHIC           AS [Hospital NHIC],
    r.City                   AS [City],
    r.Region                 AS [Region],
    r.CreationDate           AS [Resp Creation Date],
    r.ReceivedDate           AS [Lab Received Date],
    r.CompletionDate         AS [Lab Completion Date],
    r.InfluenzaA_PCR         AS [Influenza A - PCR],
    r.InfluenzaB_PCR         AS [Influenza B - PCR],
    r.RSV_PCR                AS [RSV - PCR],
    r.SARS_CoV2_PCR          AS [SARS-CoV-2 - PCR],
    r.MERS_CoV_PCR           AS [MERS-CoV - PCR],
    r.Parainfluenza_PCR      AS [Parainfluenza Virus - PCR],
    r.Adenovirus_PCR         AS [Adenovirus - PCR],
    r.Rhinovirus_PCR         AS [Rhinovirus - PCR],
    r.HMPV_PCR               AS [Human Metapneumovirus - PCR],
    r.InfluenzaA_H1N1_PCR    AS [Influenza A H1N1 - PCR],
    r.InfluenzaA_H1N1pdm09_PCR AS [Influenza A H1N1 pdm09 - PCR],
    r.InfluenzaA_H1N1Seas_PCR  AS [Influenza A H1N1 Seasonal - PCR],
    r.InfluenzaA_H3N2_PCR    AS [Influenza A H3N2 - PCR],
    r.InfluenzaB_Victoria_PCR  AS [Influenza B Victoria - PCR],
    r.InfluenzaB_Yamagata_PCR  AS [Influenza B Yamagata - PCR]
FROM dbo.Staging_Lab_Requisitions h
LEFT JOIN RespDeduplicated r
    ON UPPER(REPLACE(REPLACE(LTRIM(RTRIM(CAST(h.CandidateNID AS NVARCHAR(50)))), '-', ''), ' ', '')) = r.CleanNationalID
   AND r.rn = 1;
GO

-- =========================================================================
-- 3. Post-Load Grain, Match & ID Normalization Verification Query
-- =========================================================================
SELECT
    (SELECT COUNT(*) FROM dbo.Staging_Lab_Requisitions)                              AS SourceA_Staging_Rows,
    (SELECT COUNT(*) FROM dbo.Staging_Respiratory_Lab)                               AS SourceB_Staging_Rows,
    (SELECT COUNT(*) FROM dbo.vw_Lab_Report)                                         AS Combined_View_Rows,
    (SELECT COUNT(*) FROM dbo.vw_Lab_Report WHERE [Resp Sample ID] IS NOT NULL)      AS Matched_View_Rows,
    (SELECT COUNT(*) FROM dbo.Staging_Respiratory_Lab
     WHERE NationalID LIKE '%-%' OR NationalID LIKE '% %'
        OR NationalID COLLATE Latin1_General_BIN LIKE '%[a-z]%')                     AS Unnormalized_Resp_IDs;
GO

-- =========================================================================
-- 4. SQL Server Agent 2-Step Daily Orchestration Template (03:00:00 AM)
-- =========================================================================
/*
USE [msdb];
GO

DECLARE @JobId UNIQUEIDENTIFIER;
SELECT @JobId = job_id FROM dbo.sysjobs WHERE name = N'Daily_Lab_ETL_Job';

-- Step 1 -> proceed to Step 2 on success (action = 3)
EXEC dbo.sp_update_jobstep
    @job_id            = @JobId,
    @step_id           = 1,
    @on_success_action = 3;

-- Step 2 -> Respiratory CSV ETL & post-commit archival (with retries)
EXEC dbo.sp_add_jobstep
    @job_id               = @JobId,
    @step_id              = 2,
    @step_name            = N'Run_Respiratory_CSV_ETL',
    @subsystem            = N'CmdExec',
    @command              = N'"C:\Program Files\Python312\python.exe" "D:\Pipelines\src\respiratory_csv_etl.py"',
    @cmdexec_success_code = 0,
    @on_success_action    = 1,
    @on_fail_action       = 2,
    @retry_attempts       = 2,
    @retry_interval       = 5;

-- Schedule daily at 03:00:00 AM (1-hour cushion after 02:00 AM file arrival)
EXEC dbo.sp_add_jobschedule
    @job_id            = @JobId,
    @name              = N'Daily_0300AM_Lab_ETL_Schedule',
    @enabled           = 1,
    @freq_type         = 4,
    @freq_interval     = 1,
    @active_start_time = 030000;
GO
*/
