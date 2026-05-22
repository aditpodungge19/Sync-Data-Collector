import os
import re
import logging
import time
import random
import threading
import json
from dotenv import load_dotenv
from datetime import datetime, timedelta
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.exceptions import InfluxDBError
from influxdb_client.client.write_api import SYNCHRONOUS, ASYNCHRONOUS, WriteOptions
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from logging.handlers import TimedRotatingFileHandler
from utils.collector import DataSyncer, SyncProgressTracker
from utils.influx_manager import InfluxManager
from prismaSync.prisma_sync_worker import run_influx_postgres_sync_worker
try:
    from utils.mqtt_utils import MQTTClient
except Exception:
    MQTTClient = None
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

os.makedirs("logs", exist_ok=True)

app_file_handler = TimedRotatingFileHandler(
    os.path.join("logs", "app.log"),
    when="midnight",
    interval=1,
    backupCount=3,
    encoding="utf-8",
)
app_file_handler.setLevel(logging.INFO)
app_file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
root_logger = logging.getLogger()
if app_file_handler not in root_logger.handlers:
    root_logger.addHandler(app_file_handler)

prisma_logger = logging.getLogger("prisma_sync")
prisma_logger.setLevel(logging.INFO)
prisma_handler = TimedRotatingFileHandler(
    os.path.join("logs", "prisma_sync.log"),
    when="midnight",
    interval=1,
    backupCount=3,
    encoding="utf-8",
)
prisma_handler.setLevel(logging.INFO)
prisma_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
if not prisma_logger.handlers:
    prisma_logger.addHandler(prisma_handler)
prisma_logger.propagate = False

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("prisma").setLevel(logging.WARNING)

if __name__ == "__main__":
    manager = InfluxManager()

    manager.initialize()

    logging.info("\n=== INITIAL DATA COUNT ===")
    data_counts = manager.count_all(parallel=True)
    
    for sid, buckets in data_counts.items():
        logging.info(f"\nServer [{sid}]")
        if isinstance(buckets, dict):
            for bucket, count in buckets.items():
                if count is not None:
                    logging.info(f"  - {bucket}: {count:,} points")
                else:
                    logging.info(f"  - {bucket}: [Skipped or error]")
        elif isinstance(buckets, (int, float)):
            logging.info(f"  - Total: {buckets:,} points")
    
    try:
        logging.info("\n=== STARTING CONTINUOUS DATA SYNCHRONIZATION ===")
        logging.info("Starting continuous sync with adaptive polling...")
        logging.info("\n=== INITIAL DATA COUNT ===")
        initial_counts = manager.count_all(parallel=True)
        for sid, buckets in initial_counts.items():
            logging.info(f"\nServer [{sid}]")
            if isinstance(buckets, dict):
                for bucket, count in buckets.items():
                    if count is not None:
                        logging.info(f"  - {bucket}: {count:,} points")
                    else:
                        logging.info(f"  - {bucket}: [Skipped or error]")
            elif isinstance(buckets, (int, float)):
                logging.info(f"  - Total: {buckets:,} points")
        
        def log_data_counts():
            try:
                while not stop_event.is_set():
                    logging.info("\n=== CURRENT DATA COUNT ===")
                    current_time = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
                    logging.info(f"Last updated: {current_time} UTC")
                    
                    counts = manager.count_all(parallel=True)
                    for sid, buckets in counts.items():
                        logging.info(f"\nServer [{sid}]")
                        if isinstance(buckets, dict):
                            for bucket, count in buckets.items():
                                if count is not None:
                                    logging.info(f"  - {bucket}: {count:,} points")
                                else:
                                    logging.error(f"  - {bucket}: [Error counting]")
                        elif isinstance(buckets, (int, float)):
                            logging.info(f"  - Total: {buckets:,} points")
                    
                    time.sleep(15)
            except Exception as e:
                logging.error(f"Error in count logger: {e}")
        
        stop_event = threading.Event()

        count_logger = threading.Thread(target=log_data_counts, daemon=True)
        count_logger.start()

        prisma_sync_thread = threading.Thread(
            target=run_influx_postgres_sync_worker,
            kwargs={"stop_event": stop_event, "interval_seconds": 10.0},
            daemon=True,
        )
        prisma_sync_thread.start()
        
        try:
            manager.start_continuous_sync(
                initial_poll_interval=5,
                min_poll_interval=60,
                max_poll_interval=120,
                sync_window_hours=24,
                max_parallel_workers=4,
                max_retries=3
            )
        except KeyboardInterrupt:
            logging.info("\n=== STOPPING SYNCHRONIZATION ===")
        except Exception as e:
            logging.error(f"Error during synchronization: {e}")
        finally:
            stop_event.set()
            count_logger.join(timeout=5)
            if count_logger.is_alive():
                logging.warning("Count logger thread did not stop gracefully")

            prisma_sync_thread.join(timeout=5)
            if prisma_sync_thread.is_alive():
                logging.warning("Prisma sync worker thread did not stop gracefully")
            logging.info("\n=== FINAL DATA COUNT ===")
            final_counts = manager.count_all(parallel=True)
            for sid, buckets in final_counts.items():
                logging.info(f"\nServer [{sid}]")
                if isinstance(buckets, dict):
                    for bucket, count in buckets.items():
                        if count is not None:
                            logging.info(f"  - {bucket}: {count:,} points")
                        else:
                            logging.info(f"  - {bucket}: [Skipped or error]")
                elif isinstance(buckets, (int, float)):
                    logging.info(f"  - Total: {buckets:,} points")
            
            logging.info("\n=== SYNCHRONIZATION STOPPED ===")
            
    except KeyboardInterrupt:
        logging.info("\n=== STOPPING SYNCHRONIZATION ===")
    finally:
        manager.close_all()
