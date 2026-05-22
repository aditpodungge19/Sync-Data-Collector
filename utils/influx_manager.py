import os
import re
import logging
import time
import random
import json
import traceback
from dotenv import load_dotenv
from datetime import datetime, timedelta
from influxdb_client import InfluxDBClient
from influxdb_client.client.exceptions import InfluxDBError
from concurrent.futures import ThreadPoolExecutor, as_completed
from utils.collector import DataSyncer, SyncProgressTracker

try:
    from utils.mqtt_utils import MQTTClient
except Exception:
    MQTTClient = None


# ============================================
# Base Class: Common InfluxDB Server
# ============================================
class BaseInflux:
    """Base class providing connection and query helpers."""

    def __init__(self, url, token, org):
        self.url = url
        self.token = token
        self.org = org
        self.client = None

    def _connect_with_retry(self, max_retries=2, base_delay=1, max_delay=10):
        """Establish connection to InfluxDB with retry mechanism and shorter timeouts."""
        for attempt in range(max_retries):
            try:
                self.client = InfluxDBClient(
                    url=self.url,
                    token=self.token,
                    org=self.org,
                    timeout=30_000,  # Reduced from 60s to 30s
                    connection_timeout=10_000,  # 10s connection timeout
                    read_timeout=20_000,  # 20s read timeout
                    write_timeout=20_000,  # 20s write timeout
                    enable_gzip=True,
                )
                # Test the connection with a quick operation
                self.client.ready()  # This is a lightweight operation to test the connection
                logging.info(f"Connected to {self.url} ({self.org}) - Attempt {attempt + 1}")
                return True
            except Exception as e:
                if attempt < max_retries - 1:  # Not the last attempt
                    # Exponential backoff with jitter, but with a lower max delay
                    delay = min(base_delay * (2 ** attempt) + random.uniform(0, 1), max_delay)
                    logging.warning(f"Failed to connect to {self.url} (attempt {attempt + 1}/{max_retries}): {e}. Retrying in {delay:.1f}s...")
                    time.sleep(delay)
                else:
                    logging.error(f"Failed to connect to {self.url} after {max_retries} attempts: {e}")
                    self.client = None
                    # Don't fail completely, just log and continue with None client
                    return False
        return False

    def connect(self):
        """Establish connection to InfluxDB with retry mechanism."""
        self._connect_with_retry()

    def close(self):
        """Close the connection."""
        if self.client:
            self.client.close()
            logging.info(f"Closed connection to {self.url}")




# ============================================
# Class: Central Server (target buckets)
# ============================================
class InfluxCentral(BaseInflux):
    """Central InfluxDB instance that reads specific target buckets."""

    def __init__(self, url, token, org, target_buckets=None):
        super().__init__(url, token, org)
        self.target_buckets = target_buckets or []

    def list_buckets(self):
        """Return list of target bucket names matching this org's version."""
        if not self.target_buckets:
            return []
        
        # Determine org version for this instance (v2 or v3)
        org_version = 'v2' if 'v2' in self.org.lower() else 'v3' if 'v3' in self.org.lower() else None
        
        matching_buckets = []
        for bucket_name in self.target_buckets:
            # Extract server type from bucket name (e.g., "SITE-A-Monitoring" -> "SITE_A")
            server_match = re.search(r'SITE-([A-Z0-9]+)', bucket_name, re.IGNORECASE)
            if server_match:
                server_id = f"SITE_{server_match.group(1).upper()}"
                expected_org = self._get_org_for_server(server_id)
                if org_version == expected_org:
                    matching_buckets.append(bucket_name)
            else:
                # If no specific pattern, keep it
                matching_buckets.append(bucket_name)
        
        logging.info(f"[CENTRAL] Targeting {len(matching_buckets)} specific buckets for org_{org_version}")
        return matching_buckets

    def create_bucket_if_not_exists(self, bucket_name, org_name=None, retention_rules=None, description=None):
        """Create bucket if it doesn't exist on the server with retry mechanism.

        Returns:
            tuple: (success, already_existed) where success is True if bucket is available (created or already existed),
                   and already_existed is True if bucket already existed
        """
        if not self.client:
            success = self._connect_with_retry()
            if not success:
                logging.error(f"[CENTRAL] Cannot create bucket '{bucket_name}': No client connection")
                return False, False

        for attempt in range(3):  # Retry up to 3 times
            try:
                buckets_api = self.client.buckets_api()

                # Check if bucket already exists
                buckets = buckets_api.find_buckets().buckets
                existing_buckets = [b.name for b in buckets]

                if bucket_name in existing_buckets:
                    return True, True  # Success, already existed

                # Create new bucket
                bucket = buckets_api.create_bucket(
                    bucket_name=bucket_name,
                    org=org_name or self.org,
                    retention_rules=retention_rules,
                    description=description
                )

                logging.info(f"[CENTRAL] Created bucket '{bucket_name}' in org '{org_name or self.org}'")
                return True, False  # Success, newly created

            except Exception as e:
                # Check if this is a bucket conflict error (bucket already exists)
                error_str = str(e).lower()
                if ("422" in error_str or "conflict" in error_str or "already exists" in error_str or
                    "unprocessable entity" in error_str):
                    logging.info(f"[CENTRAL] Bucket '{bucket_name}' already exists (skipping creation)")
                    return True, True  # Success, already existed

                if attempt < 2:  # Not the last attempt
                    logging.warning(f"[CENTRAL] Failed to create bucket '{bucket_name}' (attempt {attempt + 1}/3): {e}. Retrying...")
                    time.sleep(1 * (2 ** attempt))  # Exponential backoff
                else:
                    logging.error(f"[CENTRAL] Failed to create bucket '{bucket_name}' after 3 attempts: {e}")
                    return False, False

        return False, False

    def validate_and_create_buckets(self):
        """Validate buckets and create missing ones based on server type mapping for this org with retry mechanism."""
        if not self.client:
            success = self._connect_with_retry()
            if not success:
                logging.error("[CENTRAL] Cannot validate buckets: No client connection")
                return []

        try:
            buckets_api = self.client.buckets_api()
            buckets = buckets_api.find_buckets().buckets
            existing_buckets = [b.name for b in buckets]

            created_buckets = []
            missing_buckets = []

            # Determine org version for this instance (v2 or v3)
            org_version = 'v2' if 'v2' in self.org.lower() else 'v3' if 'v3' in self.org.lower() else None

            # Check each target bucket
            for bucket_name in self.target_buckets:
                # Extract server type from bucket name (e.g., "SITE-A-Monitoring" -> "SITE_A")
                server_match = re.search(r'SITE-([A-Z0-9]+)', bucket_name, re.IGNORECASE)
                if server_match:
                    server_id = f"SITE_{server_match.group(1).upper()}"
                    expected_org = self._get_org_for_server(server_id)
                    if org_version == expected_org:
                        if bucket_name not in existing_buckets:
                            missing_buckets.append(bucket_name)
                else:
                    # If it doesn't follow the pattern, check if missing
                    if bucket_name not in existing_buckets:
                        missing_buckets.append(bucket_name)

            if missing_buckets:
                logging.info(f"[CENTRAL] Found {len(missing_buckets)} missing buckets for org_{org_version}: {missing_buckets}")

                # Create missing buckets in this org
                for bucket_name in missing_buckets:
                    server_match = re.search(r'SITE-([A-Z0-9]+)', bucket_name, re.IGNORECASE)
                    description = f"Auto-created bucket for {server_match.group(0)}" if server_match else "Auto-created central bucket"
                    success, already_existed = self.create_bucket_if_not_exists(
                        bucket_name=bucket_name,
                        org_name=self.org,
                        description=description
                    )
                    if success:
                        created_buckets.append(bucket_name)

            # Update existing buckets list
            if created_buckets:
                logging.info(f"[CENTRAL] Successfully created {len(created_buckets)} buckets for org_{org_version}: {created_buckets}")
            else:
                logging.info(f"[CENTRAL] No buckets needed to be created for org_{org_version}")

            return created_buckets

        except Exception as e:
            logging.error(f"[CENTRAL] Error validating/creating buckets: {e}")
            return []

    def count_all_buckets(self):
        """Count total records in target buckets only with retry mechanism."""
        if not self.client:
            success = self._connect_with_retry()
            if not success:
                return {}

        query_api = self.client.query_api()
        results = {}

        for bucket in self.list_buckets():
            for attempt in range(3):  # Retry up to 3 times per bucket
                try:
                    flux_query = f'''
                        from(bucket: "{bucket}")
                        |> range(start: 0)
                        |> count()
                        |> group()
                        |> sum()
                    '''
                    tables = query_api.query(org=self.org, query=flux_query)
                    total = sum(r.get_value() for t in tables for r in t.records)
                    results[bucket] = int(total)
                    logging.info(f"[CENTRAL] Bucket '{bucket}' → {total:,} points")
                    break  # Success, exit retry loop

                except InfluxDBError as e:
                    if "not found" in str(e).lower():
                        logging.warning(f"[CENTRAL] Skipping '{bucket}' (not found).")
                        results[bucket] = None
                        break
                    else:
                        if attempt < 2:  # Not the last attempt
                            logging.warning(f"[CENTRAL] Query failed for '{bucket}' (attempt {attempt + 1}/3): {e}. Retrying...")
                            time.sleep(1 * (2 ** attempt))  # Exponential backoff
                        else:
                            logging.error(f"[CENTRAL] Query failed for '{bucket}' after 3 attempts: {e}")
                            results[bucket] = None
                except Exception as e:
                    if attempt < 2:  # Not the last attempt
                        logging.warning(f"[CENTRAL] Error counting '{bucket}' (attempt {attempt + 1}/3): {e}. Retrying...")
                        time.sleep(1 * (2 ** attempt))  # Exponential backoff
                    else:
                        logging.error(f"[CENTRAL] Error counting '{bucket}' after 3 attempts: {e}")
                        results[bucket] = None

        return results



# ============================================
# Class: Regular Site Server (SITE_A, SITE_B, etc.)
# ============================================
class InfluxServer(BaseInflux):
    """Handles fixed bucket servers defined in .env (like SITE_A, SITE_B)."""

    def __init__(self, server_id, url, token, org, buckets):
        super().__init__(url, token, org)
        self.server_id = server_id
        self.buckets = buckets

    def validate_buckets(self):
        """Validate which buckets actually exist on this server with retry mechanism."""
        if not self.client:
            success = self._connect_with_retry()
            if not success:
                return []

        for attempt in range(3):  # Retry up to 3 times
            try:
                buckets_api = self.client.buckets_api()
                buckets = buckets_api.find_buckets().buckets
                existing_buckets = [b.name for b in buckets]
                valid_buckets = [b for b in self.buckets if b in existing_buckets]

                if len(valid_buckets) != len(self.buckets):
                    missing = [b for b in self.buckets if b not in existing_buckets]
                    logging.warning(f"[{self.server_id}] Missing buckets: {missing}")
                    logging.info(f"[{self.server_id}] Valid buckets: {valid_buckets}")

                return valid_buckets

            except Exception as e:
                if attempt < 2:  # Not the last attempt
                    logging.warning(f"[{self.server_id}] Failed to validate buckets (attempt {attempt + 1}/3): {e}. Retrying...")
                    time.sleep(1 * (2 ** attempt))  # Exponential backoff
                else:
                    logging.error(f"[{self.server_id}] Failed to validate buckets after 3 attempts: {e}")
                    return self.buckets  # fallback to configured buckets
    def count_all_records(self):
        """Count total data points in each configured bucket with retry mechanism."""
        if not self.client:
            success = self._connect_with_retry()
            if not success:
                return {}

        # Validate buckets first
        valid_buckets = self.validate_buckets()
        if not valid_buckets:
            return {}

        query_api = self.client.query_api()
        bucket_counts = {}

        for bucket in valid_buckets:
            for attempt in range(3):  # Retry up to 3 times per bucket
                try:
                    flux_query = f'''
                        from(bucket: "{bucket}")
                        |> range(start: 0)
                        |> count()
                        |> group()
                        |> sum()
                    '''
                    tables = query_api.query(org=self.org, query=flux_query)
                    total = sum(r.get_value() for t in tables for r in t.records)
                    bucket_counts[bucket] = int(total)
                    logging.info(f"[{self.server_id}] Bucket '{bucket}' → {total:,} points")
                    break  # Success, exit retry loop

                except InfluxDBError as e:
                    if "not found" in str(e).lower():
                        logging.warning(f"[{self.server_id}] Skipping missing bucket '{bucket}'.")
                        bucket_counts[bucket] = None
                        break
                    else:
                        if attempt < 2:  # Not the last attempt
                            logging.warning(f"[{self.server_id}] Query failed for '{bucket}' (attempt {attempt + 1}/3): {e}. Retrying...")
                            time.sleep(1 * (2 ** attempt))  # Exponential backoff
                        else:
                            logging.error(f"[{self.server_id}] Query failed for '{bucket}' after 3 attempts: {e}")
                            bucket_counts[bucket] = None
                except Exception as e:
                    if attempt < 2:  # Not the last attempt
                        logging.warning(f"[{self.server_id}] Unexpected error for '{bucket}' (attempt {attempt + 1}/3): {e}. Retrying...")
                        time.sleep(1 * (2 ** attempt))  # Exponential backoff
                    else:
                        logging.error(f"[{self.server_id}] Unexpected error for '{bucket}' after 3 attempts: {e}")
                        bucket_counts[bucket] = None

        # Also report missing buckets from configuration
        for bucket in self.buckets:
            if bucket not in valid_buckets:
                bucket_counts[bucket] = None

        return bucket_counts



# ============================================
# Class: InfluxManager
# ============================================
class InfluxManager:
    """Orchestrates all site and central servers."""

    def __init__(self):
        # Try to load .env, fall back to .env.example if .env doesn't exist
        env_file = '.env'
        if not os.path.exists(env_file):
            env_file = '.env.example'
            logging.warning(f"[CONFIG] .env file not found, using {env_file} for configuration")
        load_dotenv(env_file)
        self.servers = self._load_site_servers()
        self.centrals = self._load_central_server()
        # Initialize MQTT (optional)
        self.mqtt = None
        if MQTTClient is not None and os.getenv("MQTT_HOST"):
            try:
                self.mqtt = MQTTClient()
                if not self.mqtt.connect():
                    self.mqtt = None
            except Exception as e:
                logging.warning(f"[MQTT] Disabled (init failed): {e}")

    def _load_site_servers(self):
        env = os.environ
        pattern = re.compile(r"^SERVER_([A-Z0-9\._]+)_(URL|TOKEN|ORG|BUCKET.*)$")
        servers = {}

        for key, value in env.items():
            match = pattern.match(key)
            if match:
                sid, param = match.groups()
                servers.setdefault(sid, {})[param] = value.strip('"')

        objs = {}
        for sid, cfg in servers.items():
            buckets = [v for k, v in cfg.items() if k.startswith("BUCKET")]
            if not buckets:
                continue
            objs[sid] = InfluxServer(
                server_id=sid,
                url=cfg.get("URL"),
                token=cfg.get("TOKEN"),
                org=cfg.get("ORG"),
                buckets=buckets
            )

        logging.info(f"Loaded {len(objs)} site servers: {list(objs.keys())}")
        return objs

    def _load_central_server(self):
        url = os.getenv("INFLUXDB_CENTRAL_URL")
        tokenv2 = os.getenv("INFLUXDB_CENTRAL_TOKENV2")
        tokenv3 = os.getenv("INFLUXDB_CENTRAL_TOKENV3")
        org_v2 = os.getenv("INFLUXDB_CENTRAL_ORGV2")
        org_v3 = os.getenv("INFLUXDB_CENTRAL_ORGV3")

        if not url:
            logging.warning("Central server URL not configured.")
            return {}
            
        if not tokenv2 or not tokenv3 or tokenv2 == '""' or tokenv3 == '""':
            logging.warning("Central server tokens not configured or empty. Using example configuration - sync will be simulated.")
            return {}

        # Load target buckets for central server from separate variables
        target_buckets = []
        central_vars = [key for key in os.environ.keys() if key.startswith("CENTRAL_")]
        logging.info(f"[CENTRAL] Found central environment variables: {central_vars}")

        for key, value in os.environ.items():
            if key.startswith("CENTRAL_") and "_BUCKET" in key:
                logging.info(f"[CENTRAL] Processing variable: {key} = {value}")
                if value and value.strip():
                    target_buckets.append(value.strip())

        logging.info(f"[CENTRAL] Parsed target buckets: {target_buckets}")

        # Also support legacy CENTRAL_TARGET_BUCKETS format as fallback
        if not target_buckets:
            target_buckets_str = os.getenv("CENTRAL_TARGET_BUCKETS", "")
            if target_buckets_str:
                target_buckets = [b.strip() for b in target_buckets_str.split(",") if b.strip()]

        logging.info(f"Loaded central server: {url}")
        logging.info(f"Central server target buckets: {target_buckets}")

        centrals = {}

        # Create instance for org_v2 if available
        if org_v2:
            central_v2 = InfluxCentral(url=url, token=tokenv2, org=org_v2, target_buckets=target_buckets)
            logging.info(f"[CENTRAL] Connecting to org_v2: {org_v2}")
            central_v2.connect()
            if central_v2.client:
                created_buckets = central_v2.validate_and_create_buckets()
                if created_buckets:
                    logging.info(f"[CENTRAL] Successfully created buckets for org_v2: {created_buckets}")
                else:
                    logging.info("[CENTRAL] All target buckets already exist or validation completed for org_v2")
            else:
                logging.error("[CENTRAL] Failed to connect to central server for org_v2")
            centrals['v2'] = central_v2

        # Create instance for org_v3 if available
        if org_v3:
            central_v3 = InfluxCentral(url=url, token=tokenv3, org=org_v3, target_buckets=target_buckets)
            logging.info(f"[CENTRAL] Connecting to org_v3: {org_v3}")
            central_v3.connect()
            if central_v3.client:
                created_buckets = central_v3.validate_and_create_buckets()
                if created_buckets:
                    logging.info(f"[CENTRAL] Successfully created buckets for org_v3: {created_buckets}")
                else:
                    logging.info("[CENTRAL] All target buckets already exist or validation completed for org_v3")
            else:
                logging.error("[CENTRAL] Failed to connect to central server for org_v3")
            centrals['v3'] = central_v3

        logging.info(f"[CENTRAL] Available org_v2: {org_v2}, org_v3: {org_v3}")
        return centrals

    def initialize(self):
        """Initialize all servers and validate connections with retry mechanism."""
        logging.info("Initializing all servers...")

        # Validate site servers with retry
        failed_servers = []
        for sid, server in self.servers.items():
            logging.info(f"Validating {sid} server...")
            success = server._connect_with_retry()
            if success and server.client:
                valid_buckets = server.validate_buckets()
                logging.info(f"[{sid}] Ready with buckets: {valid_buckets}")
            else:
                logging.error(f"[{sid}] Failed to connect after all retry attempts")
                failed_servers.append(sid)

        # Central servers validation is now done in _load_central_server()
        # Just log the status
        for org_key, central in self.centrals.items():
            if central and central.client:
                logging.info(f"[CENTRAL-{org_key.upper()}] Ready with target buckets: {central.list_buckets()}")
            else:
                logging.warning(f"[CENTRAL-{org_key.upper()}] Central server not connected")

        # Report failed servers
        if failed_servers:
            logging.warning(f"Failed to connect to {len(failed_servers)} servers: {failed_servers}")
        else:
            logging.info("All servers connected successfully")

    def _get_bucket_label(self, bucket_name):
        """Convert bucket name to display label (e.g., 'pod_monitoring' -> 'Monitoring')."""
        if bucket_name == 'pod_monitoring':
            return 'Monitoring'
        elif bucket_name == 'power_monitoring':
            return 'Power'
        return bucket_name.replace('_', ' ').title()

    def _publish_bucket_sync_status(self, server_id, bucket_name, processed, total, target_bucket=None):
        """
        Publish final sync status to MQTT after all processing is complete.
        
        Args:
            server_id: Source server ID (e.g., 'SITE_A')
            bucket_name: Source bucket name (e.g., 'site_a_monitoring')
            processed: Number of records processed (central count)
            total: Total number of records (site count)
            target_bucket: Optional target bucket name (if different from mapped name)
        """
        if not self.mqtt:
            return
            
        try:
            # Get target bucket name if not provided
            if target_bucket is None:
                bucket_mapper = self._get_bucket_mapper(server_id)
                target_bucket = bucket_mapper(bucket_name)
            
            # Prepare the topic with dots in server ID
            bucket_type = target_bucket.split('-')[-1]
            topic = f"syncReg/{server_id}/{bucket_type}"
            
            # Normalize None values to 0 for calculations
            processed_safe = processed or 0
            total_safe = total or 0

            # Calculate sync percentage (avoid division by zero and None)
            percentage_sync = 0
            if total_safe > 0:
                percentage_sync = min(100, (processed_safe / total_safe) * 100)

            # Calculate gap as absolute difference between site and central
            # Gap will be 0 only when counts are exactly equal
            gap = abs(total_safe - processed_safe)
            
            # Prepare the payload with final sync status
            payload = {
                'percentage_sync': round(float(percentage_sync), 2),
                'central': processed_safe,
                'site': total_safe,
                'gap': gap,
            }
            
            # Publish to MQTT
            try:
                self.mqtt.publish(topic, json.dumps(payload))
                logging.info(f"[MQTT] Published final sync status: {topic} - {payload}")
            except Exception as pub_error:
                logging.error(f"[MQTT] Failed to publish to {topic}: {pub_error}")
                
        except Exception as e:
            logging.error(f"[MQTT] Failed to publish final sync status: {e}")
            logging.error(traceback.format_exc())

    def count_all(self, parallel=True, max_workers=5):
        """Count all records from all servers and publish sync summary to MQTT."""
        results = {}
        sync_summary = {}
        
        # First collect all site data
        site_data = {}
        if parallel and self.servers:
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {executor.submit(s.count_all_records): sid for sid, s in self.servers.items()}
                for future in as_completed(futures):
                    sid = futures[future]
                    site_data[sid] = future.result()
        else:
            for sid, s in self.servers.items():
                site_data[sid] = s.count_all_records()
        
        # Process central data and publish individual bucket status
        central_data = {}
        for org_key, central in self.centrals.items():
            if not central:
                continue
                
            central_key = f"CENTRAL_{org_key.upper()}"
            central_result = central.count_all_buckets()
            central_data[org_key] = central_result
            results[central_key] = central_result
            
            # Publish sync status for each bucket in this central
            for bucket_name, central_count in central_result.items():
                results[f"{central_key}_{bucket_name}"] = central_count
                
                # Find matching server and bucket for this central bucket
                # This assumes bucket names follow the pattern SITE-{server_id_suffix}-{bucket_type}
                if '-' in bucket_name and bucket_name.startswith('SITE-'):
                    parts = bucket_name.split('-')
                    if len(parts) >= 3:
                        server_suffix = parts[1]  # e.g., 'A' from 'SITE-A-Monitoring'
                        server_id = f"SITE_{server_suffix}"
                        bucket_type = parts[2].lower()  # e.g., 'monitoring' or 'power'
                        
                        # Get the corresponding site bucket name
                        site_bucket = None
                        if 'monitoring' in bucket_type.lower():
                            site_bucket = f"site_{server_suffix.lower()}_monitoring"
                        elif 'power' in bucket_type.lower():
                            site_bucket = 'power_monitoring'
                            
                        if site_bucket and server_id in site_data and site_bucket in site_data[server_id]:
                            site_count = site_data[server_id][site_bucket]
                            # processed = central_count, total = site_count
                            self._publish_bucket_sync_status(server_id, site_bucket, central_count, site_count)
        
        # Process site data for summary
        for sid, buckets in site_data.items():
            results[sid] = buckets
            sync_summary[sid] = sum(count for count in buckets.values() if count is not None)
        
        # Calculate overall sync summary
        total_site = sum(sync_summary.values())
        total_central = sum(sum(counts.values()) for counts in central_data.values() if isinstance(counts, dict))

        # When central has caught up or is ahead, treat as fully synced (no gap)
        if total_central >= total_site:
            total_gap = 0
            total_pct = 100.0
        else:
            total_gap = total_site - total_central
            raw_pct = (total_central / total_site * 100) if total_site > 0 else 100
            # Clamp at 100% to avoid showing more than fully synced due to timing differences
            total_pct = min(100.0, raw_pct)

        # Publish overall sync summary to MQTT
        if self.mqtt:
            try:
                topic = os.getenv("MQTT_TOPIC_SYNC_SUMMARY", "regenesis/sync/summary")
                mqtt_msg = {
                    'percentage_sync': round(total_pct, 2),
                    'central': total_central,
                    'site': total_site,
                    'gap': total_gap,
                }
                self.mqtt.publish(topic, json.dumps(mqtt_msg))
                logging.info(f"[MQTT] Published sync summary to {topic}: {mqtt_msg}")
            except Exception as e:
                logging.error(f"[MQTT] Failed to publish sync summary: {e}")

        logging.info("\n=== SYNC SUMMARY ===")
        logging.info(f"Total Site Records: {total_site:,}")
        logging.info(f"Total Central Records: {total_central:,}")
        logging.info(f"Sync Percentage: {total_pct:.2f}%")
        logging.info(f"Records to Sync: {total_gap:,}")
        logging.info("===================\n")

        return results

    def _get_org_for_server(self, server_id):
        """Determine which organization (v2 or v3) a server should use based on its ID."""
        # For demonstration: SITE_A uses v2, other sites use v3
        return 'v2' if 'SITE_A' in server_id.upper() else 'v3'

    def _get_bucket_mapper(self, server_id):
        """Get bucket mapper function for a server."""
        def bucket_mapper(bucket_name):
            # Default mapping (can be overridden by environment variables)
            clean_id = server_id.replace('_', '-').replace('.', '-')
            mapping = {
                'site_a_monitoring': 'SITE-A-Monitoring',
                'site_b_monitoring': 'SITE-B-Monitoring',
                'site_c_monitoring': 'SITE-C-Monitoring',
                'power_monitoring': f'SITE-{clean_id}-Power',
                'energy_monitoring': f'SITE-{clean_id}-Energy',
                'sensor_data': f'SITE-{clean_id}-Sensor'
            }
            
            # Check for custom mapping in environment variables
            env_var = f"CENTRAL_{server_id.replace('.', '_')}_BUCKET_{bucket_name.upper()}"
            if env_var in os.environ:
                return os.environ[env_var]
            
            # Use default mapping or return the original name
            return mapping.get(bucket_name, bucket_name)
            
        return bucket_mapper  
    
    def _get_servers_to_sync(self, server_ids=None):
        """Get list of servers to sync, filtered by server_ids if provided."""
        # Always return a dict mapping server_id -> server object
        if server_ids:
            return {sid: s for sid, s in self.servers.items() if sid in server_ids}
        return self.servers
        
    def _get_buckets_to_sync(self, server, bucket_names=None):
        """Get list of buckets to sync for a server, filtered by bucket_names if provided."""
        if not hasattr(server, 'buckets') or not server.buckets:
            return []
            
        if bucket_names:
            return [b for b in server.buckets if b in bucket_names]
        return server.buckets
        
    def _sync_server(self, server, central, buckets=None, full_sync=False, parallel=False):
        """Sync data from a single server to central."""    
    
    def sync_all_servers_to_central(self, server_ids=None, bucket_names=None, full_sync=False, parallel=False):
        """
        Sync data from all servers to central.
        """   

    def close_all(self):
        """Close all open connections."""
        for server in self.servers.values():
            server.close()
        for central in self.centrals.values():
            central.close()
        if hasattr(self, 'mqtt') and self.mqtt:
            self.mqtt.disconnect()
            logging.info("[MQTT] Disconnected")

    def sync_buckets_using_datasyncer(self, server_ids=None, bucket_names=None, full_sync=False):
        """
        Synchronize data from site servers to central using the DataSyncer class.
        
        Args:
            server_ids: List of server IDs to sync (None for all)
            bucket_names: List of bucket names to sync (None for all)
            full_sync: If True, perform a full sync regardless of timestamps
            
        Returns:
            Dict containing sync results for each server and bucket
        """
        results = {}
        servers_to_sync = self._get_servers_to_sync(server_ids)
        
        if not servers_to_sync:
            logging.warning("No valid servers found to sync")
            return results
            
        # Initialize progress tracker
        total_buckets = sum(len(self._get_buckets_to_sync(server, bucket_names)) 
                           for server in servers_to_sync.values())
        progress = SyncProgressTracker(total_buckets, self.mqtt)
        
        for server_id, server in servers_to_sync.items():
            try:
                # Get the appropriate central server based on server_id
                org_type = self._get_org_for_server(server_id)
                central = self.centrals.get(org_type)
                
                if not central:
                    logging.error(f"No central server configured for {org_type}")
                    continue
                    
                # Get buckets to sync for this server
                buckets_to_sync = self._get_buckets_to_sync(server, bucket_names)
                if not buckets_to_sync:
                    logging.warning(f"No valid buckets found for server {server_id}")
                    continue
                    
                # Initialize DataSyncer for this server
                syncer = DataSyncer(
                    site_client=server.client,
                    central_client=central.client,
                    bucket_mapper=self._get_bucket_mapper(server_id),
                    mqtt_client=self.mqtt
                )
                
                # Sync each bucket
                results[server_id] = {}
                for bucket in buckets_to_sync:
                    try:
                        logging.info(f"[SYNC] Starting sync for {server_id}/{bucket}")
                        result = syncer.sync_bucket(bucket, full_sync=full_sync)
                        results[server_id][bucket] = result
                        
                        # Update progress
                        progress.update_progress(f"{server_id}/{bucket}", result)
                        
                    except Exception as e:
                        error_msg = f"Error syncing {server_id}/{bucket}: {str(e)}"
                        logging.error(error_msg)
                        results[server_id][bucket] = {"status": "error", "message": error_msg}
                        
            except Exception as e:
                logging.error(f"Error processing server {server_id}: {str(e)}")
                results[server_id] = {"status": "error", "message": str(e)}
                
        # Publish final summary
        self._publish_sync_summary(results)
        return results
        
    def _publish_sync_summary(self, results):
        """Publish a summary of the sync results."""
        if not self.mqtt:
            return
            
        try:
            # Calculate summary statistics
            total_synced = 0
            total_errors = 0
            total_offline = 0
            server_summaries = {}
            
            for server_id, buckets in results.items():
                server_synced = 0
                server_errors = 0
                server_offline = 0
                
                for bucket, result in buckets.items():
                    status = result.get("status")

                    # Treat normal successful syncs
                    if status in ("success", "completed"):
                        server_synced += 1
                        total_synced += 1
                    # Treat site_offline/connection timeouts as offline (skipped), not hard errors
                    elif status in ("site_offline", "connection_timeout"):
                        server_offline += 1
                        total_offline += 1
                    # Everything else is considered an actual error
                    else:
                        server_errors += 1
                        total_errors += 1
                        
                server_summaries[server_id] = {
                    "synced": server_synced,
                    "errors": server_errors,
                    "total": server_synced + server_errors + server_offline,
                    "offline": server_offline
                }
            
            # Publish summary
            summary = {
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "total_synced": total_synced,
                "total_errors": total_errors,
                "total_offline": total_offline,
                "servers": server_summaries
            }
            
            self.mqtt.publish("sync/summary", json.dumps(summary))
            logging.info(f"[SYNC] Published sync summary: {json.dumps(summary, indent=2)}")
            
        except Exception as e:
            logging.error(f"Error publishing sync summary: {str(e)}")

    def start_continuous_sync(self, initial_poll_interval=1, min_poll_interval=1, max_poll_interval=1,
                            sync_window_hours=24, max_parallel_workers=4, max_retries=3):
        """
        Start continuous synchronization with adaptive polling.
        
        Args:
            initial_poll_interval: Initial time between sync cycles in seconds
            min_poll_interval: Minimum time between sync cycles
            max_poll_interval: Maximum time between sync cycles
            sync_window_hours: Maximum time window to look back for changes
            max_parallel_workers: Maximum number of parallel sync operations
            max_retries: Maximum number of retries for failed syncs
        """
        import time
        from concurrent.futures import ThreadPoolExecutor, as_completed
        from datetime import datetime, timedelta
        
        logging.info("\n=== STARTING CONTINUOUS SYNC ===")
        logging.info(f"Sync window: {sync_window_hours} hours")
        logging.info(f"Polling interval: {initial_poll_interval}-{max_poll_interval} seconds")
        logging.info(f"Max parallel workers: {max_parallel_workers}")
        
        poll_interval = initial_poll_interval
        consecutive_errors = 0
        last_sync_time = {}
        
        try:
            while True:
                cycle_start = time.time()
                sync_results = {}
                
                try:
                    # Get all servers and their buckets
                    servers = self._get_servers_to_sync(None)
                    all_buckets = []

                    # Prepare sync tasks (collect all candidate buckets)
                    for server_id, server in servers.items():
                        org_type = "v2" if "2." in server_id else "v3"
                        central = self.centrals.get(org_type)
                        if not central:
                            continue

                        buckets = self._get_buckets_to_sync(server, None)
                        for bucket in buckets:
                            all_buckets.append((server_id, server, central, bucket))

                    # Estimate per-bucket gaps (site vs central) to prioritize largest gaps first
                    site_counts_by_server = {}
                    central_counts_by_org = {}

                    # Collect site counts once per server
                    for server_id, server in servers.items():
                        try:
                            site_counts_by_server[server_id] = server.count_all_records()
                        except Exception as e:
                            logging.error(f"[{server_id}] Failed to count site records for prioritization: {e}")
                            site_counts_by_server[server_id] = {}

                    # Collect central counts once per org
                    for org_key, central in self.centrals.items():
                        if not central:
                            continue
                        try:
                            central_counts_by_org[org_key] = central.count_all_buckets()
                        except Exception as e:
                            logging.error(f"[CENTRAL-{org_key.upper()}] Failed to count central records for prioritization: {e}")
                            central_counts_by_org[org_key] = {}

                    # Build gap per (server_id, bucket)
                    bucket_gaps = {}
                    for server_id, server, central, bucket in all_buckets:
                        # Site count
                        site_counts = site_counts_by_server.get(server_id, {})
                        site_count = site_counts.get(bucket)

                        # Central count: map site bucket -> central bucket name
                        org_type = "v2" if "2." in server_id else "v3"
                        central_counts = central_counts_by_org.get(org_type, {})
                        try:
                            mapped_bucket = self._get_bucket_mapper(server_id)(bucket)
                        except Exception:
                            mapped_bucket = None

                        central_count = central_counts.get(mapped_bucket) if mapped_bucket else None

                        if isinstance(site_count, (int, float)) and isinstance(central_count, (int, float)):
                            gap = abs(site_count - central_count)
                        else:
                            gap = 0

                        bucket_gaps[(server_id, bucket)] = gap

                    # Sort buckets by gap descending so largest gaps are synced first
                    all_buckets.sort(
                        key=lambda item: bucket_gaps.get((item[0], item[3]), 0),
                        reverse=True,
                    )

                    # Process buckets in parallel with ThreadPoolExecutor
                    with ThreadPoolExecutor(max_workers=max_parallel_workers) as executor:
                        future_to_bucket = {}
                        
                        # Submit sync tasks
                        for server_id, server, central, bucket in all_buckets:
                            # Skip if this bucket was recently synced
                            bucket_key = f"{server_id}/{bucket}"
                            last_sync = last_sync_time.get(bucket_key, 0)
                            if time.time() - last_sync < min_poll_interval:
                                continue
                                
                            # Initialize DataSyncer for this bucket
                            syncer = DataSyncer(
                                site_client=server.client,
                                central_client=central.client,
                                bucket_mapper=self._get_bucket_mapper(server_id),
                                mqtt_client=self.mqtt,
                                sync_window_hours=sync_window_hours
                            )
                            
                            # Submit sync task
                            future = executor.submit(
                                self._sync_with_retry,
                                syncer=syncer,
                                server_id=server_id,
                                bucket=bucket,
                                max_retries=max_retries
                            )
                            future_to_bucket[future] = (server_id, bucket)
                        
                        # Process completed tasks
                        for future in as_completed(future_to_bucket):
                            server_id, bucket = future_to_bucket[future]
                            bucket_key = f"{server_id}/{bucket}"
                            try:
                                result = future.result()
                                last_sync_time[bucket_key] = time.time()
                                
                                # Update results
                                if server_id not in sync_results:
                                    sync_results[server_id] = {}
                                sync_results[server_id][bucket] = result
                                
                                # Adjust polling interval based on sync result
                                if result.get('status') in ['completed', 'success']:
                                    consecutive_errors = 0
                                    # Decrease interval if sync was fast
                                    if result.get('duration', 0) < poll_interval / 2:
                                        poll_interval = max(min_poll_interval, poll_interval * 0.9)
                                else:
                                    consecutive_errors += 1
                                    # Increase interval on errors
                                    poll_interval = min(max_poll_interval, poll_interval * 1.5)
                                    
                            except Exception as e:
                                logging.error(f"Error processing {server_id}/{bucket}: {str(e)}")
                                consecutive_errors += 1
                                poll_interval = min(max_poll_interval, poll_interval * 1.5)
                    
                    # Publish summary
                    if sync_results:
                        self._publish_sync_summary(sync_results)
                    
                except Exception as e:
                    logging.error(f"Error in sync cycle: {str(e)}")
                    consecutive_errors += 1
                    poll_interval = min(max_poll_interval, poll_interval * 2)
                
                # Calculate sleep time
                cycle_time = time.time() - cycle_start
                sleep_time = max(0, poll_interval - cycle_time)
                
                # Log status
                status = {
                    'timestamp': datetime.utcnow().isoformat(),
                    'cycle_time': f"{cycle_time:.2f}s",
                    'next_poll_in': f"{sleep_time:.2f}s",
                    'current_interval': f"{poll_interval:.2f}s",
                    'consecutive_errors': consecutive_errors,
                    'buckets_synced': sum(len(buckets) for buckets in sync_results.values())
                }
                logging.info("\n=== SYNC CYCLE COMPLETE ===")
                for k, v in status.items():
                    logging.info(f"{k.replace('_', ' ').title()}: {v}")
                
                # Sleep until next cycle
                if sleep_time > 0:
                    time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            logging.info("\n=== STOPPING CONTINUOUS SYNC ===")
        except Exception as e:
            logging.error(f"Fatal error in continuous sync: {str(e)}", exc_info=True)
        finally:
            # Cleanup connections
            if hasattr(self, 'servers'):
                for server in self.servers.values():
                    if hasattr(server, 'client') and server.client:
                        try:
                            server.client.close()
                        except Exception as e:
                            logging.error(f"Error closing server connection: {e}")
            
            if hasattr(self, 'centrals'):
                for central in self.centrals.values():
                    if hasattr(central, 'client') and central.client:
                        try:
                            central.client.close()
                        except Exception as e:
                            logging.error(f"Error closing central connection: {e}")
            
            if hasattr(self, 'mqtt') and self.mqtt:
                try:
                    self.mqtt.disconnect()
                    logging.info("[MQTT] Disconnected")
                except Exception as e:
                    logging.error(f"Error disconnecting MQTT: {e}")
    
    def _sync_with_retry(self, syncer, server_id, bucket, max_retries=3):
        """Helper method to perform sync with retries."""
        last_error = None
        
        for attempt in range(max_retries + 1):
            try:
                start_time = time.time()
                result = syncer.sync_bucket(bucket)
                result['duration'] = time.time() - start_time
                result['attempts'] = attempt + 1
                return result
            except Exception as e:
                last_error = e
                if attempt < max_retries:
                    retry_delay = min(5 * (2 ** attempt), 30)  # Exponential backoff, max 30s
                    logging.warning(
                        f"Attempt {attempt + 1}/{max_retries} failed for {server_id}/{bucket}. "
                        f"Retrying in {retry_delay}s. Error: {str(e)}"
                    )
                    time.sleep(retry_delay)
        
        # If we get here, all retries failed
        error_msg = f"Failed to sync {server_id}/{bucket} after {max_retries} attempts: {str(last_error)}"
        logging.error(error_msg)
        return {
            'status': 'error',
            'message': error_msg,
            'attempts': max_retries + 1,
            'duration': time.time() - start_time
        }


