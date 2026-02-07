CREATE TABLE [audit].[Watermarks] (
    [IngestControlID]    BIGINT         NULL,
    [LastUpdated]        DATETIME       NULL,
    [LastWatermarkValue] NVARCHAR (MAX) NULL,
    [Notes]              NVARCHAR (MAX) NULL,
    [WatermarkColumn]    NVARCHAR (MAX) NULL
);


GO

