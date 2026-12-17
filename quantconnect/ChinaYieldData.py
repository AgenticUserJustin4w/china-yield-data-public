from AlgorithmImports import *
from datetime import datetime, timedelta

# Public raw URL of the combined China 10Y CSV (columns: date,value,release_date,source).
# Swap this constant to move the file to Cloudflare R2 or another public host.
CHINA_10Y_CSV_URL = (
    "https://raw.githubusercontent.com/AgenticUserJustin4w/"
    "china-yield-data-public/main/data/china_10y_yield_combined.csv"
)


class ChinaYieldData(PythonData):
    """
    China 10Y Government Bond Yield custom data (LEAN PythonData).

    Reads a CSV whose first two columns are date,value:
        date,value,release_date,source        (combined file, 4 columns)
        2024-12-17,1.7237,2024-12-17,china_snapshot
    or the older 2-column layout:
        Date,China10Y
        2024-12-17,1.7237
    Dates must be ISO YYYY-MM-DD.

    Conventions follow QC's CSV Format Example (snake_case attributes):
      https://www.quantconnect.com/docs/v2/writing-algorithms/importing-data/streaming-data/custom-securities/csv-format-example
    time is a datetime (not date); end_time = time + 1 day, so the point is
    emitted at the start of the next day (LEAN places points at end_time).
    """

    def get_source(self, config: SubscriptionDataConfig, date: datetime, is_live: bool) -> SubscriptionDataSource:
        return SubscriptionDataSource(
            CHINA_10Y_CSV_URL,
            SubscriptionTransportMedium.REMOTE_FILE,
            FileFormat.CSV,
        )

    def reader(self, config: SubscriptionDataConfig, line: str, date: datetime, is_live: bool) -> BaseData:
        if line is None:
            return None
        line = line.strip().lstrip("\ufeff")
        if not line:
            return None

        parts = line.split(",")
        if len(parts) < 2:
            return None

        first = parts[0].strip()
        if first.lower() == "date":  # header row
            return None

        try:
            data_dt = datetime.strptime(first, "%Y-%m-%d")
            value = float(parts[1].strip())
        except ValueError:
            # PythonData has no Debug(); skip malformed lines.
            return None

        if value != value:  # NaN
            return None

        item = ChinaYieldData()
        item.symbol = config.symbol
        item.time = data_dt
        item.end_time = data_dt + timedelta(days=1)
        item.value = value

        # Optional provenance columns from the combined file.
        if len(parts) >= 3 and parts[2].strip():
            item["release_date"] = parts[2].strip()
        if len(parts) >= 4 and parts[3].strip():
            item["source"] = parts[3].strip()
        return item
