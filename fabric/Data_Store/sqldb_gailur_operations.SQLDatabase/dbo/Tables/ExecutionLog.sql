-- When an attempt exists, derive its report through ExecutionRuns. Never store both links.
CREATE TABLE [dbo].[ExecutionLog]
(
    [LogID]          NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [LoggedAt]       DATETIME2(6) NOT NULL,
    [ExecutionRunID] NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [ReportRunID]    NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [ErrorCode]      VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [ErrorMessage]   NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,

    CONSTRAINT [PK_ExecutionLog] PRIMARY KEY CLUSTERED ([LogID]),
    CONSTRAINT [FK_ExecutionLog_Execution] FOREIGN KEY ([ExecutionRunID])
        REFERENCES [dbo].[ExecutionRuns] ([ExecutionRunID]),
    CONSTRAINT [FK_ExecutionLog_Report] FOREIGN KEY ([ReportRunID])
        REFERENCES [dbo].[ReportRuns] ([ReportRunID]),
    CONSTRAINT [CK_ExecutionLog_Link] CHECK
    (
        ([ExecutionRunID] IS NOT NULL AND [ReportRunID] IS NULL
         AND DATALENGTH([ExecutionRunID]) = 2 * LEN([ExecutionRunID]))
        OR
        ([ExecutionRunID] IS NULL AND [ReportRunID] IS NOT NULL
         AND DATALENGTH([ReportRunID]) = 2 * LEN([ReportRunID]))
    ),
    CONSTRAINT [CK_ExecutionLog_ID] CHECK
    (
        [LogID] LIKE N'[A-Za-z0-9]%' AND [LogID] NOT LIKE N'%[^A-Za-z0-9_-]%'
        AND [LogID] LIKE N'%[A-Za-z_-]%' AND DATALENGTH([LogID]) = 2 * LEN([LogID])
    ),
    -- Exact code/message pairs only. Do not interpolate inputs, paths or exception details.
    CONSTRAINT [CK_ExecutionLog_Message] CHECK
    (
        DATALENGTH([ErrorCode]) = LEN([ErrorCode])
        AND DATALENGTH([ErrorMessage]) = 2 * LEN([ErrorMessage])
        AND (
            ([ErrorCode] = 'DENIED' AND [ErrorMessage] = N'Access denied. Check the assigned permissions before retrying.')
            OR ([ErrorCode] = 'TECHNICAL_FAILURE' AND [ErrorMessage] = N'The operation failed. Check service availability and reconcile the run.')
            OR ([ErrorCode] = 'INVALID_PREFILL' AND [ErrorMessage] = N'The prefilled template failed validation. Check the approved template version.')
            OR ([ErrorCode] = 'CANCELLED' AND [ErrorMessage] = N'The operation was cancelled. Check the last confirmed state before retrying.')
            OR ([ErrorCode] = 'GENERATION_FAILED' AND [ErrorMessage] = N'Report generation failed. Review the required inputs before retrying.')
            OR ([ErrorCode] = 'TRANSFER_FAILED' AND [ErrorMessage] = N'Transfer failed. Check the destination and confirm whether delivery occurred.')
        )
    )
);
GO
