-- Owner-maintained NonProd pilot only. No seed, permissions or notebook mutation interface.
-- One decision covers direct interactive list/open of the mapped originals and append/readback
-- of dbo.DocumentInventory and dbo.AttachmentHierarchy only. Initialization is a separate right.
CREATE TABLE [dbo].[BronzeInventoryApprovals]
(
    [AuthorizationRef] UNIQUEIDENTIFIER NOT NULL,
    [CaseRef] UNIQUEIDENTIFIER NOT NULL,
    [MappingETag] VARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [PrincipalID] UNIQUEIDENTIFIER NOT NULL,
    [WorkspaceID] UNIQUEIDENTIFIER NOT NULL,
    [LakehouseID] UNIQUEIDENTIFIER NOT NULL,
    [DatabaseName] NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [ApprovedBy] UNIQUEIDENTIFIER NOT NULL,
    [ApprovedAt] DATETIME2(6) NOT NULL,
    [ExpiresAt] DATETIME2(6) NOT NULL,
    [RevokedAt] DATETIME2(6) NULL,
    [CanList] BIT NOT NULL,
    [CanOpen] BIT NOT NULL,
    [CanAppend] BIT NOT NULL,
    [CanReadback] BIT NOT NULL,
    [CanInitialize] BIT NOT NULL,
    [PilotSlot] TINYINT NOT NULL,
    CONSTRAINT [PK_BronzeInventoryApprovals] PRIMARY KEY CLUSTERED ([AuthorizationRef]),
    CONSTRAINT [CK_BronzeInventoryApprovals_Scope] CHECK
    (
        [PilotSlot] = 1 AND [AuthorizationRef] <> [CaseRef] AND [WorkspaceID] <> [LakehouseID]
        AND [AuthorizationRef] <> '00000000-0000-0000-0000-000000000000'
        AND [CaseRef] <> '00000000-0000-0000-0000-000000000000'
        AND [PrincipalID] <> '00000000-0000-0000-0000-000000000000'
        AND [WorkspaceID] <> '00000000-0000-0000-0000-000000000000'
        AND [LakehouseID] <> '00000000-0000-0000-0000-000000000000'
        AND [ApprovedBy] <> '00000000-0000-0000-0000-000000000000'
        AND LEN([MappingETag]) >= 3 AND LEFT([MappingETag], 1) = '"' AND RIGHT([MappingETag], 1) = '"'
        AND SUBSTRING([MappingETag], 2, LEN([MappingETag]) - 2) NOT LIKE '%[^-a-zA-Z0-9_.:]%'
        AND LEN([DatabaseName]) > 0 AND DATALENGTH([DatabaseName]) = 2 * LEN([DatabaseName])
        AND [ApprovedAt] < [ExpiresAt] AND [ExpiresAt] <= DATEADD(DAY, 1, [ApprovedAt])
        AND ([RevokedAt] IS NULL OR [RevokedAt] >= [ApprovedAt])
    )
);
GO

-- Explicitly retire an expired decision before replacing it. Retain history for reconciliation.
CREATE UNIQUE NONCLUSTERED INDEX [UX_BronzeInventoryApprovals_Pilot]
    ON [dbo].[BronzeInventoryApprovals] ([PilotSlot]) WHERE [RevokedAt] IS NULL;
GO
