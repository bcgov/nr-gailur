-- Insert one authorized attempt, or read one caller-owned attempt and its error without writing.
-- Pass the trusted UTC start with microseconds. Never resume work on a duplicate or uncertain start.
CREATE PROCEDURE [dbo].[usp_StartExecution]
    @ExecutionRunID NVARCHAR(MAX),
    @PrincipalRef NVARCHAR(MAX),
    @ReadOnly BIT,
    @ActivityRef NVARCHAR(MAX) = NULL,
    @AuthorizationRef NVARCHAR(MAX) = NULL,
    @Stage NVARCHAR(MAX) = NULL,
    @Mode NVARCHAR(MAX) = NULL,
    @StartedAt DATETIMEOFFSET(6) = NULL,
    @EvidenceCaptureID NVARCHAR(MAX) = NULL,
    @ReportRunID NVARCHAR(MAX) = NULL,
    @SectionID NVARCHAR(MAX) = NULL,
    @ParentExecutionRunID NVARCHAR(MAX) = NULL,
    @RetryOfExecutionRunID NVARCHAR(MAX) = NULL,
    @BaselineCaptureID NVARCHAR(MAX) = NULL,
    @PendingCaptureID NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    IF @@TRANCOUNT <> 0 OR @ReadOnly IS NULL
        THROW 51000, 'Use a standalone request with an explicit operation.', 1;
    SET XACT_ABORT ON;
    BEGIN TRY
        -- Fail closed for unmapped identities. Never use a caller-supplied name as proof of identity.
        IF DATALENGTH(SUSER_SID()) <> 16 OR SUSER_SID() IS NULL OR @PrincipalRef IS NULL
            OR DATALENGTH(@PrincipalRef) <> 72
            OR LOWER(@PrincipalRef) COLLATE Latin1_General_100_BIN2 <>
               LOWER(CONVERT(NVARCHAR(36), CONVERT(UNIQUEIDENTIFIER, SUSER_SID())))
            OR @ExecutionRunID IS NULL OR DATALENGTH(@ExecutionRunID) > 256
            OR DATALENGTH(@ExecutionRunID) <> 2 * LEN(@ExecutionRunID)
            THROW 51001, 'Invalid execution scope.', 1;

        -- One irreversible reservation before any possible append. Never bind on a replayed request.
        IF @PendingCaptureID IS NOT NULL
        BEGIN
            IF @ReadOnly <> 0 OR @BaselineCaptureID IS NOT NULL OR @AuthorizationRef IS NOT NULL
                OR @StartedAt IS NULL OR DATEPART(TZOFFSET, @StartedAt) <> 0
                OR @ActivityRef IS NULL OR DATALENGTH(@ActivityRef) <> 2 * LEN(@ActivityRef)
                OR @EvidenceCaptureID IS NOT NULL OR @ParentExecutionRunID IS NOT NULL
                OR @RetryOfExecutionRunID IS NOT NULL OR @ReportRunID IS NOT NULL OR @SectionID IS NOT NULL
                OR @Stage IS NOT NULL OR @Mode IS NOT NULL
                OR DATALENGTH(@PendingCaptureID) <> 86
                OR LEFT(@PendingCaptureID, 7) COLLATE Latin1_General_100_BIN2 <> N'bronze-'
                OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(@PendingCaptureID, 8, 36)) IS NULL
                THROW 51029, 'Invalid pending inventory capture.', 1;
            BEGIN TRANSACTION;
            UPDATE dbo.ExecutionRuns WITH (UPDLOCK, HOLDLOCK)
            SET EvidenceCaptureID = @PendingCaptureID
            WHERE ExecutionRunID = @ExecutionRunID AND PrincipalRef = @PrincipalRef
              AND ActivityRef = @ActivityRef AND StartedAt = @StartedAt AND ExecutionRunID LIKE N'scan2-%'
              AND Stage = 'inventory' AND Mode = 'interactive' AND Status = 'Running'
              AND AuthorizationRef IS NULL AND EvidenceCaptureID IS NULL AND ReceiptRef IS NULL
              AND ParentExecutionRunID IS NULL AND RetryOfExecutionRunID IS NULL
              AND ReportRunID IS NULL AND SectionID IS NULL;
            IF @@ROWCOUNT <> 1 THROW 51030, 'Pending inventory not confirmed.', 1;
            COMMIT TRANSACTION;
            SELECT @ExecutionRunID AS ExecutionRunID, @PendingCaptureID AS EvidenceCaptureID;
            RETURN;
        END;

        -- A running writer can check one content-addressed baseline without table SELECT rights.
        IF @BaselineCaptureID IS NOT NULL
        BEGIN
            IF @ReadOnly <> 1 OR DATALENGTH(@BaselineCaptureID) <> 86
                OR LEFT(@BaselineCaptureID, 7) COLLATE Latin1_General_100_BIN2 <> N'bronze-'
                OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(@BaselineCaptureID, 8, 36)) IS NULL
                OR (@AuthorizationRef IS NOT NULL AND DATALENGTH(@AuthorizationRef) <> 2 * LEN(@AuthorizationRef))
                OR DATALENGTH(@ActivityRef) <> 2 * LEN(@ActivityRef)
                OR NOT EXISTS (SELECT 1 FROM dbo.ExecutionRuns
                    WHERE ExecutionRunID = @ExecutionRunID AND PrincipalRef = @PrincipalRef
                      AND Stage = 'inventory' AND Status = 'Running' AND EvidenceCaptureID IS NULL
                      AND AuthorizationRef IS NOT DISTINCT FROM @AuthorizationRef AND ActivityRef = @ActivityRef
                      AND (@AuthorizationRef IS NOT NULL OR (Mode = 'interactive'
                           AND ParentExecutionRunID IS NULL AND RetryOfExecutionRunID IS NULL
                           AND ReportRunID IS NULL AND SectionID IS NULL)))
                THROW 51008, 'Inventory reservation not confirmed.', 1;

            -- A foreign or conflicting receipt must not be disclosed or treated as a new capture.
            IF EXISTS (SELECT 1 FROM dbo.ExecutionRuns
                WHERE Stage = 'inventory' AND EvidenceCaptureID = @BaselineCaptureID
                  AND (PrincipalRef <> @PrincipalRef OR AuthorizationRef IS DISTINCT FROM @AuthorizationRef
                       OR Status <> 'Succeeded'))
                THROW 51020, 'Inventory history needs reconciliation.', 1;
            -- Exactly one pair: two NULLs mean absent. No row means conflicting receipts.
            SELECT MIN(StartedAt), MIN(ReceiptRef)
            FROM dbo.ExecutionRuns
            WHERE Stage = 'inventory' AND Status = 'Succeeded' AND EvidenceCaptureID = @BaselineCaptureID
              AND PrincipalRef = @PrincipalRef AND AuthorizationRef IS NOT DISTINCT FROM @AuthorizationRef
            HAVING COUNT(DISTINCT ReceiptRef) <= 1;
            RETURN;
        END;

        IF @ReadOnly = 1
        BEGIN
            -- Separate post-commit read. Multiple log rows must remain visible as a conflict.
            SELECT TOP (2) r.ExecutionRunID, r.Stage, r.Mode, r.PrincipalRef, r.ActivityRef,
                r.AuthorizationRef, r.StartedAt, r.EvidenceCaptureID, r.ReportRunID, r.SectionID,
                r.ParentExecutionRunID, r.RetryOfExecutionRunID, r.Status, r.EndedAt,
                r.OutcomeCode, r.FailureCode, r.ReceiptRef,
                l.LogID, l.LoggedAt, l.ExecutionRunID, l.ReportRunID, l.ErrorCode, l.ErrorMessage
            FROM dbo.ExecutionRuns AS r
            LEFT JOIN dbo.ExecutionLog AS l ON l.ExecutionRunID = r.ExecutionRunID
            WHERE r.ExecutionRunID = @ExecutionRunID AND r.PrincipalRef = @PrincipalRef;
            RETURN;
        END;

        -- Validate before conversion to narrower columns, including single-character sections.
        IF @StartedAt IS NULL OR DATEPART(TZOFFSET, @StartedAt) <> 0
            OR (@AuthorizationRef IS NULL AND
                (@ParentExecutionRunID IS NOT NULL OR @RetryOfExecutionRunID IS NOT NULL
                 OR @ReportRunID IS NOT NULL OR @SectionID IS NOT NULL OR @EvidenceCaptureID IS NOT NULL
                 OR (@Stage COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM N'discovery'
                     AND (@Stage COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM N'inventory'
                          OR @Mode COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM N'interactive'
                          OR LEFT(@ExecutionRunID, 6) COLLATE Latin1_General_100_BIN2 <> N'scan2-'
                          OR DATALENGTH(@ExecutionRunID) <> 84
                          OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(@ExecutionRunID, 7, 36)) IS NULL))))
            OR CONVERT(DATETIME2(6), @StartedAt) > SYSUTCDATETIME()
            OR DATALENGTH(@Stage) > 96 OR DATALENGTH(@Mode) > 96
            OR @Stage COLLATE Latin1_General_100_BIN2 LIKE N'%[^a-z]%'
            OR @Mode COLLATE Latin1_General_100_BIN2 LIKE N'%[^a-z]%'
            OR DATALENGTH(@ActivityRef) > 512 OR DATALENGTH(@AuthorizationRef) > 512
            OR DATALENGTH(@EvidenceCaptureID) > 256 OR DATALENGTH(@ReportRunID) > 256
            OR DATALENGTH(@ParentExecutionRunID) > 256 OR DATALENGTH(@RetryOfExecutionRunID) > 256
            OR (@SectionID IS NOT NULL AND (DATALENGTH(@SectionID) <> 2
                OR @SectionID COLLATE Latin1_General_100_BIN2 NOT IN (N'F', N'I')))
            THROW 51002, 'Invalid start fields.', 1;

        BEGIN TRANSACTION;
        -- Only a terminal scan under the pending-before-write protocol with no pending capture
        -- and the exact committed error is known not to have written. Older failures stay held.
        IF @Stage = N'inventory' AND EXISTS
            (SELECT 1 FROM dbo.ExecutionRuns AS r WITH (UPDLOCK, HOLDLOCK)
             WHERE r.Stage = 'inventory' AND (r.Status = 'Running'
                 OR (r.Status IN ('Failed', 'Rejected') AND
                     ((r.AuthorizationRef IS NOT NULL AND r.AuthorizationRef IS NOT DISTINCT FROM @AuthorizationRef)
                      OR (r.AuthorizationRef IS NULL AND
                          (r.EvidenceCaptureID IS NOT NULL OR r.ReceiptRef IS NOT NULL
                           OR LEFT(r.ExecutionRunID, 6) <> N'scan2-' OR DATALENGTH(r.ExecutionRunID) <> 84
                           OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(r.ExecutionRunID, 7, 36)) IS NULL
                           OR (SELECT COUNT_BIG(*) FROM dbo.ExecutionLog AS l
                               WHERE l.ExecutionRunID = r.ExecutionRunID) <> 1
                           OR NOT EXISTS (SELECT 1 FROM dbo.ExecutionLog AS l
                               WHERE l.LogID = r.ExecutionRunID AND l.ExecutionRunID = r.ExecutionRunID
                                 AND l.ReportRunID IS NULL AND l.ErrorCode = r.FailureCode AND l.LoggedAt = r.EndedAt)))))))
            THROW 51009, 'Reconcile inventory before starting another attempt.', 1;

        IF EXISTS (SELECT 1 FROM dbo.ExecutionRuns WITH (UPDLOCK, HOLDLOCK)
                   WHERE ExecutionRunID = @ExecutionRunID)
            THROW 51003, 'Attempt exists. Reconcile before retrying.', 1;

        IF @ReportRunID IS NOT NULL AND NOT EXISTS
            (SELECT 1 FROM dbo.ReportRuns WITH (HOLDLOCK)
             WHERE ReportRunID = @ReportRunID AND EvidenceCaptureID = @EvidenceCaptureID
               AND RequestedByRef = @PrincipalRef)
            THROW 51004, 'Report scope not confirmed.', 1;

        IF @ParentExecutionRunID IS NOT NULL AND NOT EXISTS
            (SELECT 1 FROM dbo.ExecutionRuns WITH (HOLDLOCK)
             WHERE ExecutionRunID = @ParentExecutionRunID AND PrincipalRef = @PrincipalRef
               AND StartedAt < @StartedAt AND (EvidenceCaptureID IS NULL OR EvidenceCaptureID = @EvidenceCaptureID)
               AND ReportRunID IS NOT DISTINCT FROM @ReportRunID
               AND (SectionID IS NULL OR SectionID = @SectionID))
            THROW 51005, 'Parent scope not confirmed.', 1;

        -- The filtered unique index also prevents concurrent successors of the same failure.
        IF @RetryOfExecutionRunID IS NOT NULL AND NOT EXISTS
            (SELECT 1 FROM dbo.ExecutionRuns WITH (UPDLOCK, HOLDLOCK)
             WHERE ExecutionRunID = @RetryOfExecutionRunID AND PrincipalRef = @PrincipalRef
               AND Status IN ('Failed', 'Rejected') AND AuthorizationRef IS DISTINCT FROM @AuthorizationRef
               AND StartedAt < @StartedAt AND EndedAt <= @StartedAt AND Stage = @Stage
               AND EvidenceCaptureID IS NOT DISTINCT FROM @EvidenceCaptureID
               AND ReportRunID IS NOT DISTINCT FROM @ReportRunID
               AND SectionID IS NOT DISTINCT FROM @SectionID)
            THROW 51006, 'Retry scope not confirmed.', 1;

        INSERT dbo.ExecutionRuns
            (ExecutionRunID, Stage, Mode, PrincipalRef, ActivityRef, AuthorizationRef, StartedAt,
             EvidenceCaptureID, ReportRunID, SectionID, ParentExecutionRunID, RetryOfExecutionRunID, Status)
        VALUES
            (@ExecutionRunID, @Stage, @Mode, @PrincipalRef, @ActivityRef, @AuthorizationRef, @StartedAt,
             @EvidenceCaptureID, @ReportRunID, @SectionID, @ParentExecutionRunID, @RetryOfExecutionRunID, 'Running');
        COMMIT TRANSACTION;
        SELECT @ExecutionRunID AS ExecutionRunID, 'Running' AS Status;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW 51007, 'Start or read not confirmed. Reconcile the original attempt.', 1;
    END CATCH;
END;
GO
