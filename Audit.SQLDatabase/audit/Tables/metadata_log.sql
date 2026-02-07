CREATE TABLE [audit].[metadata_log] (
    [ExcelPath]      NVARCHAR (MAX) NULL,
    [InvalidRecords] BIGINT         NULL,
    [LoadType]       NVARCHAR (MAX) NULL,
    [Message]        NVARCHAR (MAX) NULL,
    [RunId]          NVARCHAR (MAX) NULL,
    [Sheet]          NVARCHAR (MAX) NULL,
    [Stage]          NVARCHAR (MAX) NULL,
    [Status]         NVARCHAR (MAX) NULL,
    [Timestamp]      NVARCHAR (MAX) NULL,
    [TotalRecords]   BIGINT         NULL,
    [ValidRecords]   BIGINT         NULL
);


GO

