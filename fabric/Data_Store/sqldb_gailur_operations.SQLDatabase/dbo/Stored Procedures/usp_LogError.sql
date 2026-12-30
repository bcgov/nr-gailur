-- Log a fixed message against a failed execution, or against a report with no execution.
-- Execution errors share the finish transaction, ID and UTC instant. Report errors use a stable event ID.
CREATE PROCEDURE [dbo].[usp_LogError]
    @LogID NVARCHAR(MAX),
    @PrincipalRef NVARCHAR(MAX),
    @ErrorCode NVARCHAR(MAX),
    @ReadOnly BIT,
    @ExecutionRunID NVARCHAR(MAX) = NULL,
    @ReportRunID NVARCHAR(MAX) = NULL,
    @EvidenceCaptureID NVARCHAR(MAX) = NULL,
    @AuthorizationRef NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Nested BIT = CASE WHEN @@TRANCOUNT > 0 THEN 1 ELSE 0 END;
    IF @Nested = 1 AND (@ExecutionRunID IS NULL OR @ReadOnly = 1)
        THROW 51020, 'Unexpected transaction scope.', 1;
    SET XACT_ABORT ON;
    BEGIN TRY
        DECLARE @Message NVARCHAR(256) = CASE @ErrorCode COLLATE Latin1_General_100_BIN2
            WHEN N'DENIED' THEN N'Access denied. Check the assigned permissions before retrying.'
            WHEN N'TECHNICAL_FAILURE' THEN N'The operation failed. Check service availability and reconcile the run.'
            WHEN N'INVALID_PREFILL' THEN N'The prefilled template failed validation. Check the approved template version.'
            WHEN N'CANCELLED' THEN N'The operation was cancelled. Check the last confirmed state before retrying.'
            WHEN N'GENERATION_FAILED' THEN N'Report generation failed. Review the required inputs before retrying.'
            WHEN N'TRANSFER_FAILED' THEN N'Transfer failed. Check the destination and confirm whether delivery occurred.' END;
        IF @Message IS NULL OR @ReadOnly IS NULL OR DATALENGTH(@ErrorCode) <> 2 * LEN(@ErrorCode)
            OR SUSER_SID() IS NULL OR DATALENGTH(SUSER_SID()) <> 16 OR DATALENGTH(@PrincipalRef) <> 72
            OR LOWER(@PrincipalRef) COLLATE Latin1_General_100_BIN2 <>
               LOWER(CONVERT(NVARCHAR(36), CONVERT(UNIQUEIDENTIFIER, SUSER_SID())))
            OR @LogID IS NULL OR DATALENGTH(@LogID) > 256 OR DATALENGTH(@LogID) <> 2 * LEN(@LogID)
            OR (@ExecutionRunID IS NULL AND @ReportRunID IS NULL)
            OR (@ExecutionRunID IS NOT NULL AND (@ReportRunID IS NOT NULL OR @EvidenceCaptureID IS NOT NULL
                OR @AuthorizationRef IS NOT NULL OR @LogID COLLATE Latin1_General_100_BIN2 <> @ExecutionRunID))
            OR DATALENGTH(@ExecutionRunID) <> 2 * LEN(@ExecutionRunID)
            OR DATALENGTH(@ReportRunID) <> 2 * LEN(@ReportRunID)
            OR DATALENGTH(@EvidenceCaptureID) <> 2 * LEN(@EvidenceCaptureID)
            OR DATALENGTH(@AuthorizationRef) <> 2 * LEN(@AuthorizationRef)
            THROW 51021, 'Invalid error scope.', 1;

        IF @Nested = 0 BEGIN TRANSACTION;
        DECLARE @LoggedAt DATETIME2(6);
        IF @ExecutionRunID IS NOT NULL
        BEGIN
            SELECT @LoggedAt = EndedAt FROM dbo.ExecutionRuns WITH (UPDLOCK, HOLDLOCK)
            WHERE ExecutionRunID = @ExecutionRunID AND PrincipalRef = @PrincipalRef
              AND Status IN ('Failed', 'Rejected') AND FailureCode = @ErrorCode;
            IF @LoggedAt IS NULL
                THROW 51022, 'Failed attempt not found.', 1;
        END
        ELSE IF NOT EXISTS
            (SELECT 1 FROM dbo.ReportRuns WITH (UPDLOCK, HOLDLOCK)
             WHERE ReportRunID = @ReportRunID AND EvidenceCaptureID = @EvidenceCaptureID
               AND RequestedByRef = @PrincipalRef AND AuthorizationRef = @AuthorizationRef)
            THROW 51023, 'Report scope not confirmed.', 1;

        IF NOT EXISTS (SELECT 1 FROM dbo.ExecutionLog WITH (UPDLOCK, HOLDLOCK) WHERE LogID = @LogID)
        BEGIN
            -- A separate client call cannot repair an unconfirmed execution finish.
            IF @ReadOnly = 1 OR (@ExecutionRunID IS NOT NULL AND @Nested = 0)
                OR (@ReportRunID IS NOT NULL AND EXISTS
                    (SELECT 1 FROM dbo.ExecutionRuns WITH (HOLDLOCK) WHERE ReportRunID = @ReportRunID))
                THROW 51024, 'Error link cannot be created.', 1;
            INSERT dbo.ExecutionLog (LogID, LoggedAt, ExecutionRunID, ReportRunID, ErrorCode, ErrorMessage)
            VALUES (@LogID, COALESCE(@LoggedAt, SYSUTCDATETIME()), @ExecutionRunID, @ReportRunID, @ErrorCode, @Message);
        END;
        IF NOT EXISTS
            (SELECT 1 FROM dbo.ExecutionLog WHERE LogID = @LogID
             AND ExecutionRunID IS NOT DISTINCT FROM @ExecutionRunID AND ReportRunID IS NOT DISTINCT FROM @ReportRunID
             AND ErrorCode = @ErrorCode AND ErrorMessage = @Message AND (@LoggedAt IS NULL OR LoggedAt = @LoggedAt))
            THROW 51025, 'Conflicting error event.', 1;
        IF @Nested = 0
        BEGIN
            COMMIT TRANSACTION;
            SELECT LogID, LoggedAt, ExecutionRunID, ReportRunID, ErrorCode, ErrorMessage
            FROM dbo.ExecutionLog WHERE LogID = @LogID;
        END;
    END TRY
    BEGIN CATCH
        IF @Nested = 0 AND XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW 51026, 'Error not confirmed. Reconcile the original event.', 1;
    END CATCH;
END;
GO
