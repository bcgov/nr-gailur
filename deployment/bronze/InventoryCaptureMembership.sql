-- Spark SQL only, outside Fabric Git sync. Run once after approval in the target
-- workspace with dlh_gailur_bronze attached as the default lakehouse.
-- Require the existing inventory pair to be empty or separately reconciled.
-- An existing object is a stop for schema review, never a reason to replace it.
CREATE TABLE `dlh_gailur_bronze`.`dbo`.`InventoryCaptureMembership` (
    `CaseID` STRING NOT NULL,
    `EvidenceCaptureID` STRING NOT NULL,
    `OccurrenceID` STRING NOT NULL,
    `PreviousCaptureID` STRING,
    `DocumentCaptureID` STRING,
    `EdgeCaptureID` STRING,
    `CoverageGaps` STRING
) USING DELTA;
