CREATE TABLE [audit].[RunStats] (
    [DurationSeconds]  FLOAT (53)     NULL,
    [EndTime]          DATETIME       NULL,
    [IngestControlID]  BIGINT         NULL,
    [RecordsInserted]  BIGINT         NULL,
    [RecordsProcessed] BIGINT         NULL,
    [RunGUID]          NVARCHAR (MAX) NULL,
    [StartTime]        DATETIME       NULL,
    [Status]           NVARCHAR (MAX) NULL
);


GO

