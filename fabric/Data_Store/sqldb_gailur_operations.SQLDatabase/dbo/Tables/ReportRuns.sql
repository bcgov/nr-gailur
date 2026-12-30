-- One intentional report request. Keep evidence, rule content and output files outside this table.
CREATE TABLE [dbo].[ReportRuns]
(
    [ReportRunID]          NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [RequestID]            NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [CaseRef]              NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [EvidenceCaptureID]    NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [RequestedByRef]       NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [AuthorizationRef]     NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [BusinessRuleVersion]  VARCHAR(64)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [TechnicalRuleVersion] VARCHAR(64)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [SelectionReceiptRef]  NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [SelectedAt]           DATETIME2(6) NOT NULL,
    [RequestedAt]          DATETIME2(6) NOT NULL,
    [PriorReportRunID]     NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [ChangeCode]           VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NULL,
    [Status]               VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [UpdatedAt]            DATETIME2(6) NOT NULL,
    [CompletedAt]          DATETIME2(6) NULL,
    [OutcomeCode]          VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NULL,
    [OutputRef]            NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NULL,
    [TransferStatus]       VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NULL,
    [TransferReceiptRef]   NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NULL,

    CONSTRAINT [PK_ReportRuns] PRIMARY KEY CLUSTERED ([ReportRunID]),
    CONSTRAINT [UQ_ReportRuns_Request] UNIQUE ([RequestID]),
    CONSTRAINT [UQ_ReportRuns_ReportCapture] UNIQUE ([ReportRunID], [EvidenceCaptureID]),
    CONSTRAINT [FK_ReportRuns_Prior] FOREIGN KEY ([PriorReportRunID])
        REFERENCES [dbo].[ReportRuns] ([ReportRunID]),
    CONSTRAINT [CK_ReportRuns_References] CHECK
    (
        [ReportRunID] <> [RequestID]
        AND [ReportRunID] LIKE N'[A-Za-z0-9]%' AND [ReportRunID] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [ReportRunID] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([ReportRunID]) = 2 * LEN([ReportRunID])
        AND [RequestID] LIKE N'[A-Za-z0-9]%' AND [RequestID] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [RequestID] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([RequestID]) = 2 * LEN([RequestID])
        AND [CaseRef] LIKE N'[A-Za-z0-9]%' AND [CaseRef] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [CaseRef] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([CaseRef]) = 2 * LEN([CaseRef])
        AND [EvidenceCaptureID] LIKE N'[A-Za-z0-9]%' AND [EvidenceCaptureID] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [EvidenceCaptureID] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([EvidenceCaptureID]) = 2 * LEN([EvidenceCaptureID])
        AND [RequestedByRef] LIKE N'[A-Za-z0-9]%' AND [RequestedByRef] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [RequestedByRef] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([RequestedByRef]) = 2 * LEN([RequestedByRef])
        AND [AuthorizationRef] LIKE N'[A-Za-z0-9]%' AND [AuthorizationRef] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [AuthorizationRef] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([AuthorizationRef]) = 2 * LEN([AuthorizationRef])
        AND [SelectionReceiptRef] LIKE N'[A-Za-z0-9]%' AND [SelectionReceiptRef] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [SelectionReceiptRef] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([SelectionReceiptRef]) = 2 * LEN([SelectionReceiptRef])
        AND ([OutputRef] IS NULL OR
             ([OutputRef] LIKE N'[A-Za-z0-9]%' AND [OutputRef] NOT LIKE N'%[^A-Za-z0-9_-]%'
              AND [OutputRef] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([OutputRef]) = 2 * LEN([OutputRef])))
        AND ([TransferReceiptRef] IS NULL OR
             ([TransferReceiptRef] LIKE N'[A-Za-z0-9]%' AND [TransferReceiptRef] NOT LIKE N'%[^A-Za-z0-9_-]%'
              AND [TransferReceiptRef] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([TransferReceiptRef]) = 2 * LEN([TransferReceiptRef])))
    ),
    CONSTRAINT [CK_ReportRuns_Versions] CHECK
    (
        [BusinessRuleVersion] LIKE '[0-9]%.[0-9]%' AND [BusinessRuleVersion] NOT LIKE '%[^0-9.]%'
        AND [BusinessRuleVersion] NOT LIKE '%..%' AND [BusinessRuleVersion] NOT LIKE '%.'
        AND DATALENGTH([BusinessRuleVersion]) = LEN([BusinessRuleVersion])
        AND [TechnicalRuleVersion] LIKE '[0-9]%.[0-9]%' AND [TechnicalRuleVersion] NOT LIKE '%[^0-9.]%'
        AND [TechnicalRuleVersion] NOT LIKE '%..%' AND [TechnicalRuleVersion] NOT LIKE '%.'
        AND DATALENGTH([TechnicalRuleVersion]) = LEN([TechnicalRuleVersion])
    ),
    CONSTRAINT [CK_ReportRuns_Change] CHECK
    (
        ([PriorReportRunID] IS NULL AND [ChangeCode] IS NULL)
        OR ([PriorReportRunID] IS NOT NULL AND [PriorReportRunID] <> [ReportRunID]
            AND DATALENGTH([PriorReportRunID]) = 2 * LEN([PriorReportRunID])
            AND [ChangeCode] IS NOT NULL AND [ChangeCode] IN ('INPUT_CHANGE', 'COMPARISON')
            AND DATALENGTH([ChangeCode]) = LEN([ChangeCode]))
    ),
    CONSTRAINT [CK_ReportRuns_Lifecycle] CHECK
    (
        [RequestedAt] <= [SelectedAt] AND [SelectedAt] <= [UpdatedAt]
        AND DATALENGTH([Status]) = LEN([Status])
        AND (
            ([Status] IN ('Pending', 'Running', 'Held')
             AND [CompletedAt] IS NULL AND [OutcomeCode] IS NULL AND [OutputRef] IS NULL)
            OR
            ([CompletedAt] IS NOT NULL AND [CompletedAt] BETWEEN [SelectedAt] AND [UpdatedAt]
             AND [OutcomeCode] IS NOT NULL AND DATALENGTH([OutcomeCode]) = LEN([OutcomeCode])
             AND (([Status] = 'Succeeded' AND [OutcomeCode] = 'GENERATED' AND [OutputRef] IS NOT NULL)
                  OR ([Status] = 'Failed' AND [OutcomeCode] IN ('GENERATION_FAILED', 'CANCELLED')
                      AND [OutputRef] IS NULL)))
        )
    ),
    -- Successful generation does not imply a transfer.
    CONSTRAINT [CK_ReportRuns_Transfer] CHECK
    (
        ([TransferStatus] IS NULL AND [TransferReceiptRef] IS NULL)
        OR ([Status] = 'Succeeded' AND [OutputRef] IS NOT NULL AND [TransferStatus] IS NOT NULL
            AND DATALENGTH([TransferStatus]) = LEN([TransferStatus])
            AND (([TransferStatus] = 'Pending' AND [TransferReceiptRef] IS NULL)
                 OR ([TransferStatus] = 'Confirmed' AND [TransferReceiptRef] IS NOT NULL)))
    )
);
GO
