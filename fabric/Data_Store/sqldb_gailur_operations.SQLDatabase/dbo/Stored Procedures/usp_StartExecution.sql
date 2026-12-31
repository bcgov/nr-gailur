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
    @CaseRef UNIQUEIDENTIFIER = NULL,
    @WorkspaceID UNIQUEIDENTIFIER = NULL,
    @LakehouseID UNIQUEIDENTIFIER = NULL,
    @InventoryAction NVARCHAR(MAX) = NULL,
    @MappingETag NVARCHAR(MAX) = NULL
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

        -- The pilot has no caller-selected schema, destination tables or broader processing rights.
        -- Keep the decision locked until the start commits. Check-only calls never insert a row.
        IF @ReadOnly = 0 BEGIN TRANSACTION;
        IF (@ReadOnly = 0 AND @Stage COLLATE Latin1_General_100_BIN2 = N'inventory')
            OR @InventoryAction IS NOT NULL OR @BaselineCaptureID IS NOT NULL
        BEGIN
            IF @Mode COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM N'interactive'
                OR DATALENGTH(@Mode) <> 22 OR @ActivityRef IS NULL OR LEN(@ActivityRef) = 0
                OR DATALENGTH(@ActivityRef) <> 2 * LEN(@ActivityRef)
                OR @WorkspaceID IS NULL OR @LakehouseID IS NULL
                OR @EvidenceCaptureID IS NOT NULL OR @ReportRunID IS NOT NULL OR @SectionID IS NOT NULL
                OR @ParentExecutionRunID IS NOT NULL
                OR (@InventoryAction IS NOT NULL AND (@ReadOnly <> 1 OR @BaselineCaptureID IS NOT NULL
                    OR DATALENGTH(@InventoryAction) <> 2 * LEN(@InventoryAction)
                    OR @InventoryAction COLLATE Latin1_General_100_BIN2 NOT IN
                        (N'mapping', N'resolve', N'list', N'open', N'initialize', N'append', N'readback', N'receipt')))
                THROW 51021, 'Invalid inventory scope.', 1;

            DECLARE @Decision NVARCHAR(36), @Expiry DATETIME2(6), @Initialize BIT, @ApprovedAt DATETIME2(6),
                    @ApprovedCase UNIQUEIDENTIFIER, @ApprovedETag NVARCHAR(128);
            SELECT @Decision = LOWER(CONVERT(NVARCHAR(36), AuthorizationRef)), @Expiry = ExpiresAt,
                   @Initialize = CanInitialize, @ApprovedAt = ApprovedAt,
                   @ApprovedCase = CaseRef, @ApprovedETag = MappingETag
            FROM dbo.BronzeInventoryApprovals WITH (HOLDLOCK)
            WHERE PilotSlot = 1 AND RevokedAt IS NULL AND DatabaseName = DB_NAME()
              AND PrincipalID = CONVERT(UNIQUEIDENTIFIER, SUSER_SID())
              AND WorkspaceID = @WorkspaceID AND LakehouseID = @LakehouseID
              AND CanList = 1 AND CanOpen = 1 AND CanAppend = 1 AND CanReadback = 1;
            IF @@ROWCOUNT <> 1 OR @ApprovedAt > SYSUTCDATETIME() OR @Expiry <= SYSUTCDATETIME()
                OR (@InventoryAction = N'initialize' AND @Initialize <> 1)
                THROW 51022, 'Inventory authority unavailable.', 1;

            IF @InventoryAction = N'mapping'
            BEGIN
                SELECT @ApprovedETag AS MappingETag;
                RETURN;
            END;
            IF @CaseRef IS DISTINCT FROM @ApprovedCase
                OR @MappingETag COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM @ApprovedETag
                OR DATALENGTH(@MappingETag) <> DATALENGTH(@ApprovedETag)
                THROW 51022, 'Inventory authority unavailable.', 1;
            IF @InventoryAction = N'resolve' AND @AuthorizationRef IS NULL
            BEGIN
                SELECT @Decision AS AuthorizationRef, @Expiry AS ExpiresAt, @Initialize AS CanInitialize;
                RETURN;
            END;
            IF @AuthorizationRef COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM @Decision
                OR DATALENGTH(@AuthorizationRef) <> 72
                OR (@ReadOnly = 0 AND (@StartedAt < @ApprovedAt OR @StartedAt >= @Expiry))
                THROW 51022, 'Inventory authority unavailable.', 1;
            IF @InventoryAction IS NOT NULL
            BEGIN
                IF @InventoryAction = N'resolve' OR NOT EXISTS
                    (SELECT 1 FROM dbo.ExecutionRuns WHERE ExecutionRunID = @ExecutionRunID
                     AND PrincipalRef = @PrincipalRef AND ActivityRef = @ActivityRef
                     AND AuthorizationRef = @Decision AND Stage = 'inventory' AND Mode = 'interactive'
                     AND Status = 'Running' AND StartedAt >= @ApprovedAt AND EvidenceCaptureID IS NULL)
                    THROW 51008, 'Inventory reservation not confirmed.', 1;
                SELECT @Decision AS AuthorizationRef, @Expiry AS ExpiresAt, @Initialize AS CanInitialize;
                RETURN;
            END;
        END;

        -- A running writer can check one content-addressed baseline without table SELECT rights.
        IF @BaselineCaptureID IS NOT NULL
        BEGIN
            IF @ReadOnly <> 1 OR DATALENGTH(@BaselineCaptureID) <> 86
                OR LEFT(@BaselineCaptureID, 7) COLLATE Latin1_General_100_BIN2 <> N'bronze-'
                OR TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING(@BaselineCaptureID, 8, 36)) IS NULL
                OR DATALENGTH(@AuthorizationRef) <> 2 * LEN(@AuthorizationRef)
                OR DATALENGTH(@ActivityRef) <> 2 * LEN(@ActivityRef)
                OR NOT EXISTS (SELECT 1 FROM dbo.ExecutionRuns
                    WHERE ExecutionRunID = @ExecutionRunID AND PrincipalRef = @PrincipalRef
                      AND Stage = 'inventory' AND Mode = 'interactive' AND Status = 'Running'
                      AND StartedAt >= @ApprovedAt AND EvidenceCaptureID IS NULL
                      AND AuthorizationRef = @AuthorizationRef AND ActivityRef = @ActivityRef)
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
              AND PrincipalRef = @PrincipalRef AND AuthorizationRef = @AuthorizationRef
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
                (@Stage COLLATE Latin1_General_100_BIN2 IS DISTINCT FROM N'discovery'
                 OR @ParentExecutionRunID IS NOT NULL OR @RetryOfExecutionRunID IS NOT NULL))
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

        -- Serialize both Delta targets. A lost start or an unresolved failure is not a retry.
        IF @Stage = N'inventory' AND EXISTS
            (SELECT 1 FROM dbo.ExecutionRuns WITH (UPDLOCK, HOLDLOCK)
             WHERE Stage = 'inventory' AND (Status = 'Running'
                 OR (AuthorizationRef = @AuthorizationRef AND Status IN ('Failed', 'Rejected'))))
            THROW 51009, 'Reconcile inventory before starting another attempt.', 1;
        IF @Stage = N'inventory' AND @Expiry <= SYSUTCDATETIME()
            THROW 51022, 'Inventory authority unavailable.', 1;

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
