import os
from datetime import datetime
from typing import Optional

from dotenv import load_dotenv
from influxdb_client import InfluxDBClient
from influxdb_client.client.exceptions import InfluxDBError


class InfluxDBQuery:
    def __init__(self, env_file: str = ".env", server_id: str = ""):
        self.env_file = env_file
        self.server_id = server_id
        self.client = None
        self.query_api = None
        self.url = None
        self.token = None
        self.org = None
        self.bucket = None
        self.default_pod = server_id

    def _detect_org_version(self) -> str:
        """Return 'v2' or 'v3' for this server, matching the heuristic used by InfluxManager."""
        return "v2" if "SITE_A" in self.server_id.upper() else "v3"

    def load_environment(self):
        if not os.path.exists(self.env_file):
            self.env_file = ".env.example"
            print(f"[INFO] .env not found, using {self.env_file}")
        load_dotenv(self.env_file, override=True)

        self.url = os.getenv("INFLUXDB_CENTRAL_URL")
        org_version = self._detect_org_version()
        if org_version == "v2":
            self.token = os.getenv("INFLUXDB_CENTRAL_TOKENV2")
            self.org = os.getenv("INFLUXDB_CENTRAL_ORGV2")
        else:
            self.token = os.getenv("INFLUXDB_CENTRAL_TOKENV3")
            self.org = os.getenv("INFLUXDB_CENTRAL_ORGV3")
        bucket_env_name = f"CENTRAL_{self.server_id}_BUCKET_MONITORING"
        self.bucket = os.getenv(bucket_env_name)

        if not self.bucket:
            print(f"[WARNING] Bucket env {bucket_env_name} not found for server_id={self.server_id}, this server will be skipped in queries.")

        if not all([self.url, self.token, self.org]):
            token_var = f"INFLUXDB_CENTRAL_TOKEN{org_version.upper()}"
            org_var = f"INFLUXDB_CENTRAL_ORG{org_version.upper()}"
            missing = [var for var, val in [
                ("INFLUXDB_CENTRAL_URL", self.url),
                (token_var, self.token),
                (org_var, self.org),
            ] if not val]
            raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

    def connect(self):
        print(f"[INFO] Connecting to: {self.url}")
        self.client = InfluxDBClient(
            url=self.url,
            token=self.token,
            org=self.org,
            timeout=30_000
        )
        self.query_api = self.client.query_api()
        health = self.client.health()
        print(f"[INFO] Connection successful! Status: {health.status}")
        return health.status == "pass"

    def _query_by_measurements(self, measurements: list[str], time_range: str = "0"):
        measurements_filter = " or\n            ".join(
            [f'r._measurement == "{m}"' for m in measurements]
        )

        if time_range.startswith("-") or time_range in ("0", "0s", "0m"):
            range_start = time_range
        else:
            range_start = f'time(v: "{time_range}")'

        if not self.bucket:
            print(f"[WARNING] No bucket configured for server_id={self.server_id}, skipping query for measurements: {', '.join(measurements)}")
            return None
        print("\n[INFO] Querying Influx data for measurements:", ", ".join(measurements))
        flux_query = f'''
        from(bucket: "{self.bucket}")
          |> range(start: {range_start})
          |> filter(fn: (r) =>
            {measurements_filter}
          )
        '''

        try:
            return self.query_api.query(flux_query)
        except InfluxDBError as e:
            print(f"\n[ERROR] Query failed: {e}")
            if hasattr(e, 'response') and hasattr(e.response, 'text'):
                print(f"Response: {e.response.text}")
            return None

    def query_session(self, time_range: str = "0"):
        return self._query_by_measurements(["session"], time_range=time_range)

    def query_songs(self, time_range: str = "0"):
        return self._query_by_measurements(["songs"], time_range=time_range)

    def query_user_disclaimer(self, time_range: str = "0"):
        return self._query_by_measurements(["user_disclaimer"], time_range=time_range)

    def query_user_rating(self, time_range: str = "0"):
        return self._query_by_measurements(["user_rating"], time_range=time_range)

    def query_rating_energy(self, time_range: str = "0"):
        return self._query_by_measurements(["rating_energy"], time_range=time_range)

    def query_rating_pleasant(self, time_range: str = "0"):
        return self._query_by_measurements(["rating_pleasant"], time_range=time_range)

    def query_location(self, time_range: str = "0"):
        return self._query_by_measurements(["location"], time_range=time_range)

    def query_all_metrics(self, time_range: str = "0"):
        return self._query_by_measurements(
            ["session", "songs", "user_rating", "user_disclaimer",
             "rating_energy", "rating_pleasant", "location"],
            time_range=time_range,
        )

    def get_last_timestamp(self, measurements: list[str] | None = None, time_range: str = "0") -> Optional[datetime]:
        if measurements is None:
            measurements = ["session", "songs", "user_rating", "user_disclaimer",
                            "rating_energy", "rating_pleasant", "location"]

        tables = self._query_by_measurements(measurements, time_range=time_range)
        if not tables:
            return None

        last_ts: datetime | None = None
        for table in tables:
            for record in table.records:
                ts = record.get_time()
                if ts is None:
                    continue
                if last_ts is None or ts > last_ts:
                    last_ts = ts

        return last_ts

    def display_records(self, tables):
        if not tables:
            print("\n[WARNING] No data returned from query")
            return 0

        print("\n" + "="*80)
        print("SESSION DATA".center(80))
        print("="*80)

        record_count = 0
        for table in tables:
            for record in table.records:
                record_count += 1
                print(f"\n[RECORD {record_count}] /  {self.bucket}")
                print("-" * 40)
                for key, val in record.values.items():
                    print(f"{key}: {val}")
                print("-" * 40)

        return record_count

    def close(self):
        if self.client:
            self.client.close()
            print("\n[INFO] Database connection closed")
