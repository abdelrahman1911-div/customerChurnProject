IF DB_ID('CustomerChurnDB') IS NULL
BEGIN
    CREATE DATABASE CustomerChurnDB;
END;
GO

USE CustomerChurnDB;
GO


USE CustomerChurnDB;
GO

CREATE TABLE CustomerEvents
(
    EventID BIGINT IDENTITY(1,1) PRIMARY KEY,

    EventUUID VARCHAR(50) NOT NULL UNIQUE,

    CustomerID VARCHAR(50) NOT NULL,

    EventType VARCHAR(50) NOT NULL,

    EventTime DATETIME2 NOT NULL,

    MonthlyCharges DECIMAL(10,2),

    CallsCount INT,

    DataUsageGB DECIMAL(10,2),

    SupportCalls INT,

    ChurnStatus BIT,

    ContractType VARCHAR(50),

    Region VARCHAR(100),

    ProcessedAt DATETIME2 DEFAULT SYSDATETIME()
);
GO 


USE CustomerChurnDB;
GO

CREATE TABLE ChurnAnalytics
(
    AnalyticsID BIGINT IDENTITY(1,1) PRIMARY KEY,

    WindowStart DATETIME2 NOT NULL,

    WindowEnd DATETIME2 NOT NULL,

    TotalCustomers INT NOT NULL,

    ChurnedCustomers INT NOT NULL,

    ChurnRate DECIMAL(8,2),

    AvgMonthlyCharges DECIMAL(10,2),

    CalculatedAt DATETIME2 DEFAULT SYSDATETIME()
);
GO




USE CustomerChurnDB;
GO

CREATE INDEX IX_CustomerEvents_CustomerID
ON CustomerEvents(CustomerID);
GO

CREATE INDEX IX_CustomerEvents_EventTime
ON CustomerEvents(EventTime);
GO

CREATE INDEX IX_ChurnAnalytics_WindowStart
ON ChurnAnalytics(WindowStart);
GO
-- Check CustomerEvents columns

USE CustomerChurnDB;
GO

INSERT INTO CustomerEvents
(
    EventUUID,
    CustomerID,
    EventType,
    EventTime,
    MonthlyCharges,
    CallsCount,
    DataUsageGB,
    SupportCalls,
    ChurnStatus,
    ContractType,
    Region
)
VALUES
(
    'EVT001',
    'C001',
    'service_usage',
    SYSDATETIME(),
    250.00,
    5,
    2.5,
    1,
    0,
    'Month-to-month',
    'Cairo'
),
(
    'EVT002',
    'C002',
    'subscription_cancelled',
    SYSDATETIME(),
    500.00,
    10,
    1.5,
    4,
    1,
    'Month-to-month',
    'Alexandria'
),
(
    'EVT003',
    'C003',
    'service_usage',
    SYSDATETIME(),
    300.00,
    8,
    5.0,
    0,
    0,
    'Two years',
    'Giza'
);
GO



SELECT *
FROM CustomerEvents;
GO


INSERT INTO ChurnAnalytics
(
    WindowStart,
    WindowEnd,
    TotalCustomers,
    ChurnedCustomers,
    ChurnRate,
    AvgMonthlyCharges
)
VALUES
(
    DATEADD(MINUTE, -1, SYSDATETIME()),
    SYSDATETIME(),
    3,
    1,
    33.33,
    350.00
);
GO

SELECT *
FROM ChurnAnalytics;
GO
