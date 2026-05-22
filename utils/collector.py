import os
import json
import logging
import time
import random
from datetime import datetime, timedelta
from typing import Dict, Optional, Tuple

from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.flux_table import FluxTable
from influxdb_client.client.write_api import SYNCHRONOUS


class DataSyncer:
    """Handles data synchronization between site and central InfluxDB instances."""
    
    def __init__(self, site_client: InfluxDBClient, central_client: InfluxDBClient, 
                 bucket_mapper: callable, mqtt_client=None, sync_window_hours: int = 24):
        """
        Initialize the DataSyncer.
        
        Args:
            site_client: InfluxDB client for the site
            central_client: InfluxDB client for central
            bucket_mapper: Function to map site bucket names to central bucket names
            mqtt_client: Optional MQTT client for publishing sync status
            sync_window_hours: Number of hours of historical data to sync (default: 24)
        """
        self.site = site_client
        self.central = central_client
        self.bucket_mapper = bucket_mapper
        self.mqtt = mqtt_client
        self.sync_window_hours = sync_window_hours
        self.logger = logging.getLogger(__name__)
        # Allow automatic deduplication to be toggled via environment variable.
        # Default is enabled ("true") for backward compatibility.
        dedup_flag = os.getenv("SYNC_DEDUP_ENABLED", "true").strip().lower()
        self.enable_dedup = dedup_flag in ("1", "true", "yes", "y")

    def get_last_timestamp(self, bucket: str, is_central: bool = False, 
                          start_time: str = None, order: str = "desc") -> Optional[datetime]:
        """
        Get the first or last timestamp for a bucket.
        
        Args:
            bucket: Bucket name
            is_central: Whether to check central (True) or site (False)
            start_time: Optional start time for the query range
            order: "asc" for first record, "desc" for last record
            
        Returns:
            datetime of the first/last record, or None if no data
        """
        client = self.central if is_central else self.site
        
        # Determine the time range
        time_range = f"start: {start_time}" if start_time else "start: -2d"
        
        # Determine sort order and limit
        sort_order = "asc" if order == "asc" else "desc"
        
        query = f'''
        from(bucket: "{bucket}")
          |> range({time_range})
          |> sort(columns: ["_time"], desc: {str(sort_order == "desc").lower()})
          |> first()
          |> keep(columns: ["_time"])
        '''
        
        try:
            result = client.query_api().query(query)
            if result and len(result) > 0 and len(result[0].records) > 0:
                return result[0].records[0].get_time()
        except Exception as e:
            self.logger.error(f"Error getting {order} timestamp for {bucket}: {e}")
        return None

    def sync_bucket(self, site_bucket: str, full_sync: bool = False) -> Dict:
        """
        Synchronize data for a single bucket.
        
        Args:
            site_bucket: Source bucket name on the site
            full_sync: If True, perform full sync regardless of timestamps
            
        Returns:
            Dict containing sync results
        """
        central_bucket = self.bucket_mapper(site_bucket)
        if not central_bucket:
            return {"status": "error", "message": f"No mapping found for bucket {site_bucket}"}

        sync_result = {
            "status": "started",
            "processed": 0,
            "batches": 0,
            "errors": 0,
            "skipped": 0,
            "source_count": 0,
            "target_count": 0,
            "sync_gap": 0,
            "error_details": []
        }

        try:
            # Get initial record counts for verification
            sync_result["source_count"] = self._get_record_count(site_bucket, is_central=False)
            sync_result["target_count"] = self._get_record_count(central_bucket, is_central=True)
            sync_result["sync_gap"] = sync_result["source_count"] - sync_result["target_count"]
            
            self.logger.info(
                f"[SYNC] Starting sync for {site_bucket} -> {central_bucket} | "
                f"Source: {sync_result['source_count']:,} | "
                f"Target: {sync_result['target_count']:,} | "
                f"Gap: {sync_result['sync_gap']:,}"
            )

            # Calculate time window for sync
            time_window = timedelta(hours=self.sync_window_hours)
            window_start = (datetime.utcnow() - time_window).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
            
            if full_sync:
                start_time = "1970-01-01T00:00:00Z"
                self.logger.info(f"[SYNC] Performing full sync for {site_bucket} -> {central_bucket}")
            else:
                # Get the last timestamp from central within the time window
                central_last = self.get_last_timestamp(
                    central_bucket, 
                    is_central=True,
                    start_time=window_start
                )
                
                if central_last:
                    # Use the exact timestamp and filter in the query to avoid missing records
                    start_time = central_last.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
                    self.logger.info(f"[SYNC] Incremental sync for {site_bucket} from {start_time}")
                else:
                    # If no data in central, start from the beginning of the time window
                    start_time = window_start
                    self.logger.info(f"[SYNC] No recent data in central, syncing from {start_time}")
                
                # Get the earliest timestamp from site that's after our start time
                earliest_site = self.get_last_timestamp(
                    site_bucket, 
                    is_central=False,
                    start_time=start_time,
                    order="asc"
                )
                
                if not earliest_site:
                    self.logger.info("[SYNC] No new records to sync")
                    sync_result.update({
                        "status": "completed",
                        "message": "No new records to sync"
                    })
                    return sync_result

            # Build and execute the sync query with improved timestamp handling
            if full_sync or not central_last:
                query = f'''
                from(bucket: "{site_bucket}")
                  |> range(start: time(v: "{start_time}"))
                  |> filter(fn: (r) => r._measurement != "_monitoring" and r._measurement != "_tasks")
                '''
            else:
                # For incremental sync, include records with the same timestamp but potentially different IDs
                query = f'''
                from(bucket: "{site_bucket}")
                  |> range(start: time(v: "{start_time}"))
                  |> filter(fn: (r) => r._time >= time(v: "{start_time}")
                    and r._measurement != "_monitoring" 
                    and r._measurement != "_tasks")
                '''
            
            # Process data in chunks with retry logic
            result = self._process_sync_query(query, site_bucket, central_bucket)
            
            # Update sync result with processing details
            sync_result.update(result)
            
            # Get updated counts after sync (quick verification window)
            sync_result["source_count_after"] = self._get_record_count(site_bucket, is_central=False)
            sync_result["target_count_after"] = self._get_record_count(central_bucket, is_central=True)
            sync_result["sync_gap_after"] = sync_result["source_count_after"] - sync_result["target_count_after"]
            
            # Determine final status for this sync run
            if sync_result.get('errors', 0) > 0:
                sync_result['status'] = 'completed_with_errors'
                error_count = len(sync_result.get('error_details', []))
                sync_result['message'] = f"Completed with {error_count} errors"
            elif sync_result.get('processed', 0) > 0:
                sync_result['status'] = 'completed'
                sync_result['message'] = f"Successfully synced {sync_result['processed']} records"
            else:
                sync_result['status'] = 'no_data'
                sync_result['message'] = "No data found to sync"
            
            # Log final status with detailed metrics
            self.logger.info(
                f"[SYNC] Sync completed for {site_bucket} -> {central_bucket} | "
                f"Status: {sync_result['status']} | "
                f"Processed: {sync_result.get('processed', 0):,} | "
                f"Errors: {len(sync_result.get('error_details', [])):,} | "
                f"Final Gap: {sync_result['sync_gap_after']:,}"
            )
            
            if sync_result['error_details']:
                self.logger.warning(f"[SYNC] Error details: {json.dumps(sync_result['error_details'][:5], indent=2)}")
                if len(sync_result['error_details']) > 5:
                    self.logger.warning(f"[SYNC] ... and {len(sync_result['error_details']) - 5} more errors")

            # Ensure final state is an exact match between site and central when
            # automatic deduplication is enabled. When disabled, we return the
            # raw sync_result (no destructive operations).
            if self.enable_dedup:
                return self._ensure_exact_match(site_bucket, central_bucket, sync_result)

            self.logger.info(
                f"[DEDUP] Automatic deduplication is DISABLED via SYNC_DEDUP_ENABLED; "
                f"returning sync result without cleanup for {site_bucket} -> {central_bucket}."
            )
            return sync_result
            
        except Exception as e:
            error_msg = f"Error syncing {site_bucket}: {str(e)}"
            self.logger.error(error_msg)
            return {"status": "error", "message": error_msg}

    def _get_record_count(self, bucket: str, is_central: bool = False) -> int:
        """Get the total record count for a bucket."""
        client = self.central if is_central else self.site
        try:
            query = f'''
            from(bucket: "{bucket}")
              |> range(start: 0)
              |> count()
              |> yield(name: "count")
            '''
            result = client.query_api().query(query)
            if result and len(result) > 0 and len(result[0].records) > 0:
                return int(result[0].records[0].get_value() or 0)
            return 0
        except Exception as e:
            self.logger.error(f"Error getting record count for {bucket}: {str(e)}")
            return 0

    def _process_sync_query(self, query: str, source_bucket: str, target_bucket: str) -> Dict:
        """
        Process the sync query and write to target bucket.
        
        Args:
            query: Flux query to execute
            source_bucket: Source bucket name (for logging)
            target_bucket: Target bucket name (for writing)
            
        Returns:
            Dict containing sync statistics and status
        """
        result = {
            "processed": 0, 
            "batches": 0, 
            "errors": 0, 
            "skipped": 0,
            "status": "started",
            "error_details": []
        }
        query_api = self.site.query_api()
        start_time = datetime.utcnow()
        
        try:
            # Log the query for debugging
            self.logger.debug(f"[SYNC] Executing query: {query}")
            
            # Get the query stream with a timeout
            stream = query_api.query_stream(
                query=query,
                params={"timeout": "300s"}  # 5 minute timeout
            )
            
            # Update status
            result['status'] = 'in_progress'
            points = []
            batch_size = 0
            
            for record in stream:
                try:
                    # Skip records without measurement
                    if not record.get_measurement():
                        result["skipped"] += 1
                        continue
                        
                    # Convert record to point
                    point = Point(record.get_measurement())
                    
                    # Add time
                    if record.get_time():
                        point.time(record.get_time())
                    
                    # Add tags (exclude system fields)
                    for key, value in record.values.items():
                        if key not in ['result', 'table', '_start', '_stop', '_time', '_value', '_field', '_measurement']:
                            if value is not None:  # Only add non-None values
                                point.tag(key, str(value))
                    
                    # Add field
                    point.field(record.get_field(), record.get_value())
                    
                    points.append(point)
                    batch_size += 1
                    
                    # Write in batches of 50,000 (optimized for performance)
                    if batch_size >= 50000:
                        batch_success = self._write_batch(points, target_bucket)
                        if batch_success:
                            result["processed"] += len(points)
                            result["batches"] += 1
                            # Log progress every 10 batches or first few batches
                            if result["batches"] <= 3 or result["batches"] % 10 == 0:
                                self.logger.info(
                                    f"[SYNC] Processed batch {result['batches']}: "
                                    f"{result['processed']:,} records | "
                                    f"Errors: {result['errors']:,}"
                                )
                        else:
                            result["errors"] += len(points)
                            result["error_details"].append({
                                "error": "Failed to write batch after retries",
                                "batch_size": len(points),
                                "timestamp": datetime.utcnow().isoformat()
                            })
                        
                        points = []
                        batch_size = 0
                        
                except Exception as e:
                    result["errors"] += 1
                    error_info = {
                        "error": str(e),
                        "record": str(record) if 'record' in locals() else None,
                        "timestamp": datetime.utcnow().isoformat()
                    }
                    result["error_details"].append(error_info)
                    if result["errors"] <= 5:  # Only log first 5 errors to avoid log spam
                        self.logger.error(f"Error processing record: {error_info}")
                    continue
                    
            # Write remaining points
            if points:
                batch_success = self._write_batch(points, target_bucket)
                if batch_success:
                    result["processed"] += len(points)
                    result["batches"] += 1
                    self.logger.info(f"[SYNC] Final batch: {len(points):,} records")
                else:
                    result["errors"] += len(points)
                    result["error_details"].append({
                        "error": "Failed to write final batch after retries",
                        "batch_size": len(points),
                        "timestamp": datetime.utcnow().isoformat()
                    })
                
            # Calculate duration and rate
            duration = (datetime.utcnow() - start_time).total_seconds()
            rate = result["processed"] / max(duration, 1)  # records per second
            
            # Update final status
            if result["errors"] > 0:
                result["status"] = "completed_with_errors"
                result["message"] = f"Completed with {result['errors']} errors"
            else:
                result["status"] = "completed"
                result["message"] = f"Successfully processed {result['processed']} records"
                
            self.logger.info(
                f"[SYNC] Sync completed. "
                f"Processed: {result['processed']} records in {duration:.2f}s "
                f"({rate:.2f} records/s)"
            )
                
            return result
            
        except Exception as e:
            error_msg = str(e)
            
            # Handle site/offline timeouts specifically (normal condition when site is down)
            timeout_markers = [
                "Read timed out",
                "ReadTimeoutError",
                "HTTPConnectionPool",
                "Connection to"  # keep legacy marker for safety
            ]
            if any(marker in error_msg for marker in timeout_markers) and "timed out" in error_msg:
                result["status"] = "site_offline"
                result["message"] = "Site InfluxDB appears offline or not responding (read timeout); sync skipped for this cycle"
                # Do not increment errors for normal offline state to avoid polluting error metrics
                self.logger.warning(
                    "[SYNC] Site offline or InfluxDB timeout for bucket %s -> %s: %s - this is normal if the site is temporarily down",
                    source_bucket,
                    target_bucket,
                    error_msg,
                )
            else:
                # Treat as real sync failure
                result["errors"] += 1
                result["status"] = "failed"
                result["message"] = f"Sync failed: {error_msg}"
                self.logger.error(f"[SYNC] Error in sync query processing: {error_msg}", exc_info=True)
                
            return result
            
        finally:
            # Ensure the stream is properly closed
            if 'stream' in locals() and hasattr(stream, 'close'):
                try:
                    stream.close()
                except Exception as e:
                    self.logger.warning(f"Error closing query stream: {str(e)}")
                    
    def _delete_bucket_data(self, central_bucket: str, start: Optional[str] = None, stop: Optional[str] = None) -> bool:
        """Delete data in a central bucket for a given time range, excluding system measurements.

        This is used as part of an automatic de-duplication step when central counts
        are higher than site counts. We intentionally clear the target range and
        then perform a full resync from site to guarantee a clean, 1:1 mirror.
        """
        try:
            start_ts = start or "1970-01-01T00:00:00Z"
            stop_ts = stop or datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
            predicate = '_measurement!="_monitoring" AND _measurement!="_tasks"'

            delete_api = self.central.delete_api()
            delete_api.delete(
                start=start_ts,
                stop=stop_ts,
                predicate=predicate,
                bucket=central_bucket,
                org=self.central.org,
            )

            self.logger.warning(
                f"[DEDUP] Deleted data in central bucket {central_bucket} from {start_ts} to {stop_ts} "
                f"(excluding _monitoring/_tasks) for clean resync"
            )
            return True
        except Exception as e:
            self.logger.error(f"[DEDUP] Failed to delete data in central bucket {central_bucket}: {e}")
            return False

    def _ensure_exact_match(self, site_bucket: str, central_bucket: str, sync_result: Dict) -> Dict:
        """Ensure central bucket is an exact mirror of site bucket.

        Flow:
        1) Run verification to compare site vs central counts.
        2) If counts match, return verification result.
        3) If central has more data than site (possible duplicates/extra data),
           delete the affected range in central and perform a full resync from site.
        4) Verify again and return the final verification result.
        """

        # First verification pass based on current sync_result
        verification = self._verify_sync(site_bucket, central_bucket, sync_result)

        status = verification.get("status")
        if status in ("error", "completed_with_errors"):
            # If sync already had hard errors, do not try aggressive cleanup automatically
            return verification

        site_count = int(verification.get("site_count", 0) or 0)
        central_count = int(verification.get("central_count", 0) or 0)

        # If counts already match, we are done
        if central_count == site_count:
            self.logger.info(
                f"[DEDUP] Site and central already match for {site_bucket} -> {central_bucket} | "
                f"Records: {site_count:,}"
            )
            return verification

        # If central has fewer records than site, this is a normal state for
        # incremental sync (e.g., data still catching up). We log but do not
        # perform destructive operations automatically.
        if central_count < site_count:
            self.logger.warning(
                f"[DEDUP] Central has fewer records than site for {site_bucket} -> {central_bucket} | "
                f"Site: {site_count:,}, Central: {central_count:,}. Leaving data untouched."
            )
            return verification

        # At this point, central_count > site_count: there are extra/duplicate
        # records in central. To guarantee exact equality, we clear the range
        # in central and perform a full resync from site.
        self.logger.warning(
            f"[DEDUP] Count mismatch detected for {site_bucket} -> {central_bucket}. "
            f"Site: {site_count:,}, Central: {central_count:,}. Initiating delete+full-resync."
        )

        # Step 1: delete data in central (safe range, excluding system measurements)
        if not self._delete_bucket_data(central_bucket):
            verification["status"] = "error"
            verification["message"] = (
                "Failed to cleanup central bucket before full resync; leaving data unchanged."
            )
            return verification

        # Step 2: perform a full resync from site after cleanup
        full_query = f'''
        from(bucket: "{site_bucket}")
          |> range(start: 0)
          |> filter(fn: (r) => r._measurement != "_monitoring" and r._measurement != "_tasks")
        '''

        self.logger.info(
            f"[DEDUP] Starting full resync for {site_bucket} -> {central_bucket} after cleanup"
        )

        full_result = self._process_sync_query(full_query, site_bucket, central_bucket)

        # Merge full_result into verification for updated processing stats
        merged_result = {**verification, **full_result}

        # Final verification after full resync
        final_verification = self._verify_sync(site_bucket, central_bucket, merged_result)

        final_site = int(final_verification.get("site_count", 0) or 0)
        final_central = int(final_verification.get("central_count", 0) or 0)

        if final_central == final_site:
            self.logger.info(
                f"[DEDUP] Full resync completed and counts now match for {site_bucket} -> {central_bucket} | "
                f"Records: {final_site:,}"
            )
        else:
            self.logger.error(
                f"[DEDUP] After full resync, counts still differ for {site_bucket} -> {central_bucket} | "
                f"Site: {final_site:,}, Central: {final_central:,}"
            )

        return final_verification

    def _write_batch(self, points: list, target_bucket: str, max_retries: int = 3) -> bool:
        """
        Write a batch of points to the central bucket with retry logic.
        
        Args:
            points: List of points to write
            target_bucket: Target bucket name
            max_retries: Maximum number of retry attempts
            
        Returns:
            bool: True if write was successful, False otherwise
        """
        for attempt in range(max_retries):
            try:
                write_api = self.central.write_api(write_options=SYNCHRONOUS)
                write_api.write(bucket=target_bucket, record=points)
                return True
            except Exception as e:
                if attempt == max_retries - 1:  # Last attempt
                    self.logger.error(
                        f"Failed to write batch of {len(points)} points to {target_bucket} "
                        f"after {max_retries} attempts: {str(e)}"
                    )
                    return False
                
                # Exponential backoff before retry
                sleep_time = (2 ** attempt) + (random.random() * 0.1)  # Add jitter
                time.sleep(sleep_time)
        return False

    def _verify_sync(self, site_bucket: str, central_bucket: str, result: Dict) -> Dict:
        """
        Verify that the sync was successful.
        
        Args:
            site_bucket: Source bucket name
            central_bucket: Target bucket name
            result: Dictionary containing sync results
            
        Returns:
            Dict with verification results and status
        """
        try:
            # If there were errors during processing, don't verify counts
            if result.get('errors', 0) > 0:
                self.logger.warning(
                    f"[VERIFY] Skipping verification due to {result['errors']} sync errors. "
                    f"Processed: {result.get('processed', 0)}, "
                    f"Batches: {result.get('batches', 0)}"
                )
                return {
                    'status': 'completed_with_errors',
                    'message': f"Sync completed with {result['errors']} errors",
                    **result
                }
                
            # Get counts after sync
            self.logger.info(f"[VERIFY] Verifying sync for {site_bucket} -> {central_bucket}")
            site_count = self._count_records(site_bucket, is_central=False)
            central_count = self._count_records(central_bucket, is_central=True)
            
            # Calculate sync metrics
            gap = abs(site_count - central_count)
            sync_percentage = (min(site_count, central_count) / max(site_count, 1)) * 100 if site_count > 0 else 0
            
            result.update({
                "status": "success",
                "site_bucket": site_bucket,
                "central_bucket": central_bucket,
                "site_count": site_count,
                "central_count": central_count,
                "gap": gap,
                "sync_percentage": sync_percentage
            })
            
            self.logger.info(
                f"[VERIFY] Sync complete: {site_bucket} -> {central_bucket}\n"
                f"  Site records: {site_count:,}\n"
                f"  Central records: {central_count:,}\n"
                f"  Gap: {gap:,} records\n"
                f"  Sync percentage: {sync_percentage:.2f}%"
            )
            
            # Publish MQTT status if available
            if self.mqtt:
                self._publish_sync_status(site_bucket, central_bucket, result)
                
            return result
            
        except Exception as e:
            error_msg = f"Verification failed: {str(e)}"
            self.logger.error(f"[VERIFY] {error_msg}")
            return {"status": "error", "message": error_msg, **result}

    def _count_records(self, bucket: str, is_central: bool = False) -> int:
        """Count records in a bucket."""
        client = self.central if is_central else self.site
        query = f'''
        from(bucket: "{bucket}")
          |> range(start: -365d)
          |> count()
        '''
        
        try:
            result = client.query_api().query(query)
            if result and len(result) > 0 and len(result[0].records) > 0:
                count = int(result[0].records[0].get_value())
                self.logger.debug(f"[COUNT] {bucket}: {count:,} records")
                return count
            return 0
        except Exception as e:
            self.logger.error(f"Error counting records in {bucket}: {str(e)}")
            return 0

    def _publish_sync_status(self, site_bucket: str, central_bucket: str, result: Dict):
        """Publish sync status to MQTT if available."""
        if not self.mqtt:
            return
            
        try:
            # Format topic: sync/site_bucket/central_bucket
            topic = f"sync/{site_bucket}/{central_bucket}"
            
            payload = {
                "status": result["status"],
                "site_bucket": site_bucket,
                "central_bucket": central_bucket,
                "site_count": result.get("site_count", 0),
                "central_count": result.get("central_count", 0),
                "processed": result.get("processed", 0),
                "batches": result.get("batches", 0),
                "errors": result.get("errors", 0),
                "gap": result.get("gap", 0),
                "sync_percentage": round(result.get("sync_percentage", 0), 2),
                "timestamp": datetime.utcnow().isoformat() + "Z"
            }
            
            self.mqtt.publish(topic, json.dumps(payload))
            self.logger.info(f"[MQTT] Published sync status to {topic}")
            
        except Exception as e:
            self.logger.error(f"Error publishing sync status: {str(e)}")


class SyncProgressTracker:
    """Tracks and reports sync progress."""
    
    def __init__(self, total_buckets: int, mqtt_client=None):
        """
        Initialize the progress tracker.
        
        Args:
            total_buckets: Total number of buckets to sync
            mqtt_client: Optional MQTT client for publishing progress
        """
        self.total_buckets = total_buckets
        self.completed_buckets = 0
        self.mqtt = mqtt_client
        self.start_time = datetime.utcnow()
        self.logger = logging.getLogger(__name__)
    
    def update_progress(self, bucket_name: str, result: Dict):
        """Update progress after syncing a bucket."""
        self.completed_buckets += 1
        progress = (self.completed_buckets / self.total_buckets) * 100
        
        elapsed = (datetime.utcnow() - self.start_time).total_seconds()
        eta = (elapsed / self.completed_buckets) * (self.total_buckets - self.completed_buckets) if self.completed_buckets > 0 else 0
        
        status = {
            "bucket": bucket_name,
            "status": result.get("status", "unknown"),
            "progress": round(progress, 2),
            "completed": self.completed_buckets,
            "total": self.total_buckets,
            "elapsed_seconds": round(elapsed, 2),
            "eta_seconds": round(eta, 2) if eta else None,
            "details": result
        }
        
        self.logger.info(
            f"[PROGRESS] {progress:.1f}% complete | "
            f"Bucket: {bucket_name} | "
            f"Status: {status['status']} | "
            f"Elapsed: {timedelta(seconds=int(elapsed))} | "
            f"ETA: {timedelta(seconds=int(eta)) if eta else 'N/A'}"
        )
        
        # Publish progress to MQTT if available
        if self.mqtt:
            try:
                self.mqtt.publish("sync/progress", json.dumps(status))
            except Exception as e:
                self.logger.error(f"Error publishing progress: {str(e)}")
        
        return status