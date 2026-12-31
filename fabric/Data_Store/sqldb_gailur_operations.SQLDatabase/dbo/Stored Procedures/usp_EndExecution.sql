-- Finish one exact start. Failure and its single controlled error commit together.
-- A matching terminal replay is read-only. Reconcile any missing acknowledgement before recovery.
CREATE PROCEDURE [dbo].[usp_EndExecution]
    @ExecutionRunID NVARCHAR(MAX),
    @PrincipalRef NVARCHAR(MAX),
    @ActivityRef NVARCHAR(MAX),
    @AuthorizationRef NVARCHAR(MAX),
    @StartedAt DATETIMEOFFSET(6),
    @OutcomeCode NVARCHAR(MAX),
    @ReceiptRef NVARCHAR(MAX),
    @BaselineCaptureID NVARCHAR(MAX) = NULL,
    @CaseRef UNIQUEIDENTIFIER = NULL,
    @WorkspaceID UNIQUEIDENTIFIER = NULL,
    @LakehouseID UNIQUEIDENTIFIER = NULL,
    @MappingETag NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    IF @@TRANCOUNT <> 0
        THROW 51010, 'Use a standalone request.', 1;
    SET XACT_ABORT ON;
    BEGIN TRY
        DECLARE @Status VARCHAR(48) = CASE @OutcomeCode COLLATE Latin1_General_100_BIN2
            WHEN N'VALIDATED' THEN 'Succeeded' WHEN N'DENIED' THEN 'Rejected'
            WHEN N'TECHNICAL_FAILURE' THEN 'Failed' WHEN N'INVALID_PREFILL' THEN 'Failed'
            WHEN N'CANCELLED' THEN 'Failed' END;
        IF @Status IS NULL OR DATALENGTH(@OutcomeCode) <> 2 * LEN(@OutcomeCode)
            OR @StartedAt IS NULL OR DATEPART(TZOFFSET, @StartedAt) <> 0
            OR SUSER_SID() IS NULL OR DATALENGTH(SUSER_SID()) <> 16 OR DATALENGTH(@PrincipalRef) <> 72
            OR LOWER(@PrincipalRef) COLLATE Latin1_General_100_BIN2 <>
               LOWER(CONVERT(NVARCHAR(36), CONVERT(UNIQUEIDENTIFIER, SUSER_SID())))
            OR DATALENGTH(@ExecutionRunID) <> 2 * LEN(@ExecutionRunID)
            OR DATALENGTH(@ActivityRef) <> 2 * LEN(@ActivityRef)
            OR DATALENGTH(@AuthorizationRef) <> 2 * LEN(@AuthorizationRef)
            OR DATALENGTH(@ReceiptRef) > 512 OR DATALENGTH(@ReceiptRef) <> 2 * LEN(@ReceiptRef)
            THROW 51011, 'Invalid outcome scope.', 1;

        BEGIN TRANSACTION;
        DECLARE @Previous VARCHAR(48), @EndedAt DATETIME2(6), @Stage VARCHAR(48), @Capture NVARCHAR(128),
                @Mode VARCHAR(48), @Expiry DATETIME2(6);
        SELECT @Previous = Status, @EndedAt = EndedAt, @Stage = Stage, @Capture = EvidenceCaptureID, @Mode = Mode
        FROM dbo.ExecutionRuns WITH (UPDLOCK, HOLDLOCK)
        WHERE ExecutionRunID = @ExecutionRunID AND PrincipalRef = @PrincipalRef
          AND ActivityRef = @ActivityRef AND AuthorizationRef IS NOT DISTINCT FROM @AuthorizationRef
          AND StartedAt = @StartedAt;
        IF @Previous IS NULL
            THROW 51012, 'Start not confirmed.', 1;

        -- Revocation blocks success, not a controlled failure or cancellation of the exact start.
        IF @Stage = 'inventory' AND @Status = 'Succeeded'
        BEGIN
            SELECT @Expiry = ExpiresAt
            FROM dbo.BronzeInventoryApprovals WITH (HOLDLOCK)
            WHERE PilotSlot = 1 AND RevokedAt IS NULL AND DatabaseName = DB_NAME()
              AND PrincipalID = CONVERT(UNIQUEIDENTIFIER, SUSER_SID())
              AND CaseRef = @CaseRef AND WorkspaceID = @WorkspaceID AND LakehouseID = @LakehouseID
              AND MappingETag = @MappingETag AND DATALENGTH(@MappingETag) = 2 * DATALENGTH(MappingETag)
              AND LOWER(CONVERT(NVARCHAR(36), AuthorizationRef)) COLLATE Latin1_General_100_BIN2 = @AuthorizationRef
              AND ApprovedAt <= @StartedAt AND ApprovedAt <= SYSUTCDATETIME()
              AND CanList = 1 AND CanOpen = 1 AND CanAppend = 1 AND CanReadback = 1;
            IF @@ROWCOUNT <> 1 OR @Expiry <= SYSUTCDATETIME() OR @Mode <> 'interactive'
                OR @BaselineCaptureID IS NULL OR @ReceiptRef IS NULL OR DATALENGTH(@ReceiptRef) <> 90
                OR LEFT(@ReceiptRef, 9) COLLATE Latin1_General_100_BIN2 <> N'readback-'
                OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(@ReceiptRef, 10, 36)) IS NULL
                OR @ReceiptRef = @ExecutionRunID
                THROW 51023, 'Inventory success not authorized.', 1;
        END;

        -- Only the successful Bronze writer resolves a previously unknown inventory capture.
        IF @BaselineCaptureID IS NOT NULL AND
            (@Stage <> 'inventory' OR @Status <> 'Succeeded' OR @ReceiptRef IS NULL
             OR DATALENGTH(@BaselineCaptureID) <> 86
             OR LEFT(@BaselineCaptureID, 7) COLLATE Latin1_General_100_BIN2 <> N'bronze-'
             OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(@BaselineCaptureID, 8, 36)) IS NULL
             OR (@Previous = 'Running' AND @Capture IS NOT NULL)
             OR (@Previous <> 'Running' AND @Capture COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM @BaselineCaptureID))
            THROW 51019, 'Invalid inventory capture.', 1;

        -- Only a successful discovery can use its own committed row as a technical receipt.
        -- Recompute the expected value on replay; never replace a different stored receipt.
        IF @Status = 'Succeeded' AND @ReceiptRef IS NULL
        BEGIN
            IF @Stage <> 'discovery'
                THROW 51018, 'Success requires a receipt.', 1;
            SET @ReceiptRef = @ExecutionRunID;
        END;

        IF @Previous = 'Running'
        BEGIN
            IF EXISTS (SELECT 1 FROM dbo.ExecutionLog WITH (HOLDLOCK) WHERE ExecutionRunID = @ExecutionRunID)
                THROW 51013, 'Unexpected existing error.', 1;
            SET @EndedAt = SYSUTCDATETIME();
            IF @Expiry IS NOT NULL AND @EndedAt >= @Expiry
                THROW 51023, 'Inventory approval expired.', 1;
            UPDATE dbo.ExecutionRuns
            SET Status = @Status, OutcomeCode = @OutcomeCode, EndedAt = @EndedAt,
                FailureCode = CASE WHEN @Status <> 'Succeeded' THEN @OutcomeCode END, ReceiptRef = @ReceiptRef,
                EvidenceCaptureID = COALESCE(@BaselineCaptureID, EvidenceCaptureID)
            WHERE ExecutionRunID = @ExecutionRunID AND Status = 'Running';
            IF @@ROWCOUNT <> 1
                THROW 51014, 'Conditional finish failed.', 1;
            IF @Status <> 'Succeeded'
                EXEC dbo.usp_LogError @LogID = @ExecutionRunID, @ExecutionRunID = @ExecutionRunID,
                    @PrincipalRef = @PrincipalRef, @ErrorCode = @OutcomeCode, @ReadOnly = 0;
        END;

        IF NOT EXISTS (SELECT 1 FROM dbo.ExecutionRuns WHERE ExecutionRunID = @ExecutionRunID
                       AND Status = @Status AND OutcomeCode = @OutcomeCode
                       AND ReceiptRef IS NOT DISTINCT FROM @ReceiptRef)
            THROW 51015, 'Conflicting terminal result.', 1;
        IF (SELECT COUNT_BIG(*) FROM dbo.ExecutionLog WITH (HOLDLOCK) WHERE ExecutionRunID = @ExecutionRunID)
                <> CASE WHEN @Status = 'Succeeded' THEN 0 ELSE 1 END
            OR (@Status <> 'Succeeded' AND NOT EXISTS
                (SELECT 1 FROM dbo.ExecutionLog WHERE ExecutionRunID = @ExecutionRunID
                 AND LogID = @ExecutionRunID AND ReportRunID IS NULL
                 AND ErrorCode = @OutcomeCode AND LoggedAt = @EndedAt))
            THROW 51016, 'Error state not confirmed.', 1;
        COMMIT TRANSACTION;
        SELECT @ExecutionRunID AS ExecutionRunID, @Status AS Status, @EndedAt AS EndedAt;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW 51017, 'Finish not confirmed. Reconcile the original attempt.', 1;
    END CATCH;
END;
GO
