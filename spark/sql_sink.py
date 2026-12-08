import os
import pyodbc
from dotenv import load_dotenv

load_dotenv()

def get_connection():
    server = os.getenv("SQL_SERVER", "localhost")
    database = os.getenv("SQL_DATABASE", "CustomerChurnDB")
    username = os.getenv("SQL_USERNAME", "")
    password = os.getenv("SQL_PASSWORD", "")
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    encrypt = os.getenv("SQL_ENCRYPT", "yes")
    trust_cert = os.getenv("SQL_TRUST_SERVER_CERTIFICATE", "yes")

    if username:
        auth = f"UID={username};PWD={password};"
    else:
        auth = "Trusted_Connection=yes;"

    connection_string = (
        f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};"
        f"{auth}Encrypt={encrypt};TrustServerCertificate={trust_cert};"
    )
    return pyodbc.connect(connection_string, autocommit=False)

def write_batch_to_sql(batch_df, batch_id):
    """
    Idempotent micro-batch sink:
    1) MERGE events by EventUUID so Spark retries do not duplicate rows.
    2) Recalculate analytics from persisted events and MERGE by window.
    """
    if batch_df.rdd.isEmpty():
        print(f"Batch {batch_id}: empty; skipped.")
        return

    columns = [
        "EventUUID", "CustomerID", "EventType", "EventTime",
        "MonthlyCharges", "CallsCount", "DataUsageGB", "SupportCalls",
        "ChurnStatus", "ContractType", "Region"
    ]
    rows = batch_df.select(*columns).collect()
    if not rows:
        return

    conn = get_connection()
    cursor = conn.cursor()
    try:
        event_merge = """
        MERGE dbo.CustomerEvents AS target
        USING (SELECT ? AS EventUUID, ? AS CustomerID, ? AS EventType,
                      ? AS EventTime, ? AS MonthlyCharges, ? AS CallsCount,
                      ? AS DataUsageGB, ? AS SupportCalls, ? AS ChurnStatus,
                      ? AS ContractType, ? AS Region) AS source
        ON target.EventUUID = source.EventUUID
        WHEN NOT MATCHED THEN
          INSERT (EventUUID, CustomerID, EventType, EventTime, MonthlyCharges,
                  CallsCount, DataUsageGB, SupportCalls, ChurnStatus,
                  ContractType, Region)
          VALUES (source.EventUUID, source.CustomerID, source.EventType,
                  source.EventTime, source.MonthlyCharges, source.CallsCount,
                  source.DataUsageGB, source.SupportCalls, source.ChurnStatus,
                  source.ContractType, source.Region);
        """

        for row in rows:
            values = []
            for name in columns:
                value = row[name]
                if name == "ChurnStatus" and value is not None:
                    value = bool(value)
                values.append(value)
            cursor.execute(event_merge, values)

        # Rebuild all five-minute windows from the event table. This makes
        # updates correct even when late events arrive in a later micro-batch.
        analytics_merge = """
        WITH CustomerPerWindow AS (
            SELECT
                DATEADD(MINUTE, (DATEDIFF(MINUTE, 0, EventTime) / 5) * 5, 0) AS WindowStart,
                CustomerID,
                MAX(CASE WHEN ChurnStatus = 1 THEN 1 ELSE 0 END) AS IsChurned,
                AVG(CAST(MonthlyCharges AS DECIMAL(10,2))) AS CustomerAvgCharges
            FROM dbo.CustomerEvents
            GROUP BY
                DATEADD(MINUTE, (DATEDIFF(MINUTE, 0, EventTime) / 5) * 5, 0),
                CustomerID
        ),
        WindowMetrics AS (
            SELECT
                WindowStart,
                DATEADD(MINUTE, 5, WindowStart) AS WindowEnd,
                COUNT(*) AS TotalCustomers,
                SUM(IsChurned) AS ChurnedCustomers,
                CAST(
                    100.0 * SUM(IsChurned) / NULLIF(COUNT(*), 0)
                    AS DECIMAL(8,2)
                ) AS ChurnRate,
                CAST(AVG(CustomerAvgCharges) AS DECIMAL(10,2)) AS AvgMonthlyCharges
            FROM CustomerPerWindow
            GROUP BY WindowStart
        )
        MERGE dbo.ChurnAnalytics AS target
        USING WindowMetrics AS source
        ON target.WindowStart = source.WindowStart
           AND target.WindowEnd = source.WindowEnd
        WHEN MATCHED THEN UPDATE SET
            TotalCustomers = source.TotalCustomers,
            ChurnedCustomers = source.ChurnedCustomers,
            ChurnRate = source.ChurnRate,
            AvgMonthlyCharges = source.AvgMonthlyCharges,
            CalculatedAt = SYSDATETIME()
        WHEN NOT MATCHED THEN INSERT
            (WindowStart, WindowEnd, TotalCustomers, ChurnedCustomers,
             ChurnRate, AvgMonthlyCharges)
        VALUES
            (source.WindowStart, source.WindowEnd, source.TotalCustomers,
             source.ChurnedCustomers, source.ChurnRate,
             source.AvgMonthlyCharges);
        """
        cursor.execute(analytics_merge)
        conn.commit()
        print(f"Batch {batch_id}: saved {len(rows)} event rows and refreshed analytics.")
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()
