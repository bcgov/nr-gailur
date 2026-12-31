-- One technical attempt per stage. Store opaque references and controlled codes only.
-- The shared writer confirms a start, ends it once and verifies the stored outcome.
CREATE TABLE [dbo].[ExecutionRuns]
(
    [ExecutionRunID]        NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [Stage]                 VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [Mode]                  VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [PrincipalRef]          NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [ActivityRef]           NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [AuthorizationRef]      NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NULL,
    [StartedAt]             DATETIME2(6) NOT NULL,
    [EvidenceCaptureID]     NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [ReportRunID]           NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [SectionID]             CHAR(1)       COLLATE Latin1_General_100_BIN2 NULL,
    [ParentExecutionRunID]  NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [RetryOfExecutionRunID] NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NULL,
    [Status]                VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NOT NULL,
    [EndedAt]               DATETIME2(6) NULL,
    [OutcomeCode]           VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NULL,
    [FailureCode]           VARCHAR(48)   COLLATE Latin1_General_100_BIN2 NULL,
    [ReceiptRef]            NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NULL,

    CONSTRAINT [PK_ExecutionRuns] PRIMARY KEY CLUSTERED ([ExecutionRunID]),
    CONSTRAINT [FK_ExecutionRuns_ReportCapture] FOREIGN KEY ([ReportRunID], [EvidenceCaptureID])
        REFERENCES [dbo].[ReportRuns] ([ReportRunID], [EvidenceCaptureID]),
    CONSTRAINT [FK_ExecutionRuns_Parent] FOREIGN KEY ([ParentExecutionRunID])
        REFERENCES [dbo].[ExecutionRuns] ([ExecutionRunID]),
    CONSTRAINT [FK_ExecutionRuns_Retry] FOREIGN KEY ([RetryOfExecutionRunID])
        REFERENCES [dbo].[ExecutionRuns] ([ExecutionRunID]),
    CONSTRAINT [CK_ExecutionRuns_Lineage] CHECK
    (
        [ExecutionRunID] <> [ActivityRef]
        AND ([ParentExecutionRunID] IS NULL OR [ParentExecutionRunID] <> [ExecutionRunID])
        AND ([RetryOfExecutionRunID] IS NULL OR [RetryOfExecutionRunID] <> [ExecutionRunID])
        AND ([ParentExecutionRunID] IS NULL OR [RetryOfExecutionRunID] IS NULL
             OR [ParentExecutionRunID] <> [RetryOfExecutionRunID])
    ),
    -- Do not let a null capture bypass the composite foreign key for report work.
    CONSTRAINT [CK_ExecutionRuns_Scope] CHECK
    (
        [Mode] IN ('interactive', 'pipeline')
        AND (
            ([Stage] IN ('register', 'discovery', 'inventory', 'prepare')
             AND [ReportRunID] IS NULL AND [SectionID] IS NULL)
            OR
            ([ReportRunID] IS NOT NULL AND [EvidenceCaptureID] IS NOT NULL
             AND DATALENGTH([ReportRunID]) = 2 * LEN([ReportRunID])
             AND (([Stage] = 'report' AND [SectionID] IS NULL)
                  OR ([Stage] = 'section' AND [SectionID] IS NOT NULL AND [SectionID] IN ('F', 'I'))))
        )
        AND ([Stage] <> 'discovery' OR [EvidenceCaptureID] IS NULL)
        AND ([Status] <> 'Succeeded' OR [Stage] = 'discovery' OR [EvidenceCaptureID] IS NOT NULL)
    ),
    CONSTRAINT [CK_ExecutionRuns_References] CHECK
    (
        [ExecutionRunID] LIKE N'[A-Za-z0-9]%' AND [ExecutionRunID] NOT LIKE N'%[^-A-Za-z0-9_]%'
        AND [ExecutionRunID] LIKE N'%[-A-Za-z_]%' AND DATALENGTH([ExecutionRunID]) = 2 * LEN([ExecutionRunID])
        AND [PrincipalRef] LIKE N'[A-Za-z0-9]%' AND [PrincipalRef] NOT LIKE N'%[^-A-Za-z0-9_]%'
        AND [PrincipalRef] LIKE N'%[-A-Za-z_]%' AND DATALENGTH([PrincipalRef]) = 2 * LEN([PrincipalRef])
        AND [ActivityRef] LIKE N'[A-Za-z0-9]%' AND [ActivityRef] NOT LIKE N'%[^-A-Za-z0-9_]%'
        AND [ActivityRef] LIKE N'%[-A-Za-z_]%' AND DATALENGTH([ActivityRef]) = 2 * LEN([ActivityRef])
        -- Only standalone discovery or a supervised interactive Bronze baseline may omit a reference.
        AND (([AuthorizationRef] IS NULL AND [ParentExecutionRunID] IS NULL AND [RetryOfExecutionRunID] IS NULL
              AND [ReportRunID] IS NULL AND [SectionID] IS NULL
              AND ([Stage] = 'discovery' OR
                   ([Stage] = 'inventory' AND [Mode] = 'interactive' AND
                     (([Status] <> 'Succeeded' AND [ReceiptRef] IS NULL AND
                       ([EvidenceCaptureID] IS NULL OR
                        ([EvidenceCaptureID] <> [ExecutionRunID] AND DATALENGTH([EvidenceCaptureID]) = 86
                         AND LEFT([EvidenceCaptureID], 7) = N'bronze-'
                         AND TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING([EvidenceCaptureID], 8, 36)) IS NOT NULL)))
                      OR ([Status] = 'Succeeded' AND [EvidenceCaptureID] IS NOT NULL AND [ReceiptRef] IS NOT NULL
                          AND [ReceiptRef] <> [ExecutionRunID] AND [EvidenceCaptureID] <> [ExecutionRunID]
                          AND DATALENGTH([EvidenceCaptureID]) = 86 AND LEFT([EvidenceCaptureID], 7) = N'bronze-'
                          AND TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING([EvidenceCaptureID], 8, 36)) IS NOT NULL
                          AND DATALENGTH([ReceiptRef]) = 90 AND LEFT([ReceiptRef], 9) = N'readback-'
                          AND TRY_CONVERT(UNIQUEIDENTIFIER, SUBSTRING([ReceiptRef], 10, 36)) IS NOT NULL)))))
             OR ([AuthorizationRef] IS NOT NULL AND [AuthorizationRef] LIKE N'[A-Za-z0-9]%'
                 AND [AuthorizationRef] NOT LIKE N'%[^-A-Za-z0-9_]%'
                 AND [AuthorizationRef] LIKE N'%[-A-Za-z_]%' AND DATALENGTH([AuthorizationRef]) = 2 * LEN([AuthorizationRef])))
        AND ([EvidenceCaptureID] IS NULL OR
             ([EvidenceCaptureID] LIKE N'[A-Za-z0-9]%' AND [EvidenceCaptureID] NOT LIKE N'%[^-A-Za-z0-9_]%'
              AND [EvidenceCaptureID] LIKE N'%[-A-Za-z_]%' AND DATALENGTH([EvidenceCaptureID]) = 2 * LEN([EvidenceCaptureID])))
        AND ([ReceiptRef] IS NULL OR
             ([ReceiptRef] LIKE N'[A-Za-z0-9]%' AND [ReceiptRef] NOT LIKE N'%[^-A-Za-z0-9_]%'
              AND [ReceiptRef] LIKE N'%[-A-Za-z_]%' AND DATALENGTH([ReceiptRef]) = 2 * LEN([ReceiptRef])))
        AND ([ParentExecutionRunID] IS NULL OR DATALENGTH([ParentExecutionRunID]) = 2 * LEN([ParentExecutionRunID]))
        AND ([RetryOfExecutionRunID] IS NULL OR DATALENGTH([RetryOfExecutionRunID]) = 2 * LEN([RetryOfExecutionRunID]))
    ),
    -- Text equality in SQL can ignore trailing spaces, even under a binary collation.
    CONSTRAINT [CK_ExecutionRuns_ExactCodes] CHECK
    (
        DATALENGTH([Stage]) = LEN([Stage]) AND DATALENGTH([Mode]) = LEN([Mode])
        AND DATALENGTH([Status]) = LEN([Status])
        AND ([OutcomeCode] IS NULL OR DATALENGTH([OutcomeCode]) = LEN([OutcomeCode]))
        AND ([FailureCode] IS NULL OR DATALENGTH([FailureCode]) = LEN([FailureCode]))
    ),
    CONSTRAINT [CK_ExecutionRuns_Outcome] CHECK
    (
        ([Status] = 'Running' AND [EndedAt] IS NULL AND [OutcomeCode] IS NULL
         AND [FailureCode] IS NULL AND [ReceiptRef] IS NULL)
        OR
        ([EndedAt] IS NOT NULL AND [EndedAt] >= [StartedAt] AND [OutcomeCode] IS NOT NULL
         AND (
             ([Status] = 'Succeeded' AND [OutcomeCode] = 'VALIDATED'
              AND [FailureCode] IS NULL AND [ReceiptRef] IS NOT NULL)
             OR
             ([FailureCode] IS NOT NULL AND [FailureCode] = [OutcomeCode]
              AND (([Status] = 'Rejected' AND [OutcomeCode] = 'DENIED')
                   OR ([Status] = 'Failed' AND [OutcomeCode] IN ('TECHNICAL_FAILURE', 'INVALID_PREFILL', 'CANCELLED'))))
         ))
    )
);
GO

-- Only one successor may claim a failed attempt. Retry a later failure by linking to that failure.
CREATE UNIQUE NONCLUSTERED INDEX [UX_ExecutionRuns_RetryOfExecutionRunID]
    ON [dbo].[ExecutionRuns] ([RetryOfExecutionRunID])
    WHERE [RetryOfExecutionRunID] IS NOT NULL;
GO
