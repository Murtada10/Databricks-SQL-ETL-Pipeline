/*
==============================================================================
Sanitized 1:1 Deduplicated Reporting View (dbo.vw_Lab_Report)
------------------------------------------------------------------------------
Joins cloud lab requisitions (dbo.Staging_Lab_Requisitions) with the latest
respiratory PCR record per normalized National/Passport ID from
dbo.Staging_Respiratory_Lab, guaranteeing zero row fan-out for Power BI.
==============================================================================
*/

CREATE OR ALTER VIEW dbo.vw_Lab_Report
AS
WITH LatestRespiratory AS (
    SELECT
        SampleID,
        Status,
        HospitalName,
        HospitalNHIC,
        City,
        Region,
        NationalID,
        CreationDate,
        ReceivedDate,
        CompletionDate,
        InfluenzaA_PCR,
        InfluenzaB_PCR,
        RSV_PCR,
        SARS_CoV2_PCR,
        MERS_CoV_PCR,
        Parainfluenza_PCR,
        Adenovirus_PCR,
        Rhinovirus_PCR,
        HMPV_PCR,
        InfluenzaA_H1N1_PCR,
        InfluenzaA_H1N1pdm09_PCR,
        InfluenzaA_H1N1Seas_PCR,
        InfluenzaA_H3N2_PCR,
        InfluenzaB_Victoria_PCR,
        InfluenzaB_Yamagata_PCR,
        SourceFileName,
        ROW_NUMBER() OVER (
            PARTITION BY NationalID
            ORDER BY
                CompletionDate DESC,
                ReceivedDate   DESC,
                CreationDate   DESC,
                SampleID       DESC
        ) AS rn
    FROM dbo.Staging_Respiratory_Lab
    WHERE NationalID IS NOT NULL
)
SELECT
    lab.RequisitionID,
    lab.SampleID,
    lab.Status,
    lab.FacilityName,
    lab.FacilityCode,
    lab.City,
    lab.Region,
    lab.NationalID,
    lab.CreationDate,
    lab.ReceivedDate,
    lab.CompletionDate,
    lab.TestName,
    lab.TestResult,
    resp.SampleID                 AS [Resp Sample ID],
    resp.Status                   AS [Resp Status],
    resp.CompletionDate           AS [Resp Completion Date],
    resp.InfluenzaA_PCR,
    resp.InfluenzaB_PCR,
    resp.RSV_PCR,
    resp.SARS_CoV2_PCR,
    resp.MERS_CoV_PCR,
    resp.Parainfluenza_PCR,
    resp.Adenovirus_PCR,
    resp.Rhinovirus_PCR,
    resp.HMPV_PCR,
    resp.InfluenzaA_H1N1_PCR,
    resp.InfluenzaA_H1N1pdm09_PCR,
    resp.InfluenzaA_H1N1Seas_PCR,
    resp.InfluenzaA_H3N2_PCR,
    resp.InfluenzaB_Victoria_PCR,
    resp.InfluenzaB_Yamagata_PCR,
    resp.SourceFileName           AS [Resp Source File]
FROM dbo.Staging_Lab_Requisitions AS lab
LEFT JOIN LatestRespiratory AS resp
    ON lab.NationalID = resp.NationalID
   AND resp.rn = 1;
GO

/*
==============================================================================
Post-Load Data Quality & 1:1 Cardinality Verification Query
Expected: Combined_View_Rows = Lab_Staging_Rows AND Unnormalized_Resp_IDs = 0
==============================================================================
*/
/*
SELECT
    (SELECT COUNT(*) FROM dbo.Staging_Lab_Requisitions)                         AS Lab_Staging_Rows,
    (SELECT COUNT(*) FROM dbo.Staging_Respiratory_Lab)                          AS Resp_Staging_Rows,
    (SELECT COUNT(*) FROM dbo.vw_Lab_Report)                                    AS Combined_View_Rows,
    (SELECT COUNT(*) FROM dbo.vw_Lab_Report WHERE [Resp Sample ID] IS NOT NULL) AS Matched_View_Rows,
    (SELECT COUNT(*) FROM dbo.Staging_Respiratory_Lab
      WHERE NationalID LIKE '%-%'
         OR NationalID LIKE '% %'
         OR NationalID COLLATE Latin1_General_BIN LIKE '%[a-z]%')               AS Unnormalized_Resp_IDs;
*/
