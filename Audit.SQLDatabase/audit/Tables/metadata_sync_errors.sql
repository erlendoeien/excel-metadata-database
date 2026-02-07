CREATE TABLE [audit].[metadata_sync_errors] (
    [Component] NVARCHAR (MAX) NULL,
    [Error]     NVARCHAR (MAX) NULL,
    [ExcelPath] NVARCHAR (MAX) NULL,
    [LoadType]  NVARCHAR (MAX) NULL,
    [Row]       BIGINT         NULL,
    [RunId]     NVARCHAR (MAX) NULL,
    [Sheet]     NVARCHAR (MAX) NULL,
    [Timestamp] NVARCHAR (MAX) NULL
);


GO

