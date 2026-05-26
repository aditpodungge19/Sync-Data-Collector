import asyncio
import hashlib
import logging
import os
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List, Set, Tuple, Union, Callable

from prisma.models import session, songs, user_disclaimer, user_rating, rating_energy, rating_pleasant, pod

from .event_repository import InfluxEventRepository


class InfluxPrismaSyncService:
    def __init__(
        self,
        server_id: str,
        location_lat: float | None = None,
        location_long: float | None = None,
        location_metadata: dict | None = None,
        client=None,
    ) -> None:
        self.server_id = server_id
        self.location_lat = location_lat
        self.location_long = location_long
        self.location_metadata = location_metadata
        self.client = client
        self.log = logging.getLogger(__name__)
        # Allow integrity checks / dedup to be toggled via environment variable.
        # Default is enabled ("true") so duplicates are cleaned up automatically.
        dedup_flag = os.getenv("PRISMA_DEDUP_ENABLED", "true").strip().lower()
        self.enable_dedup = dedup_flag in ("1", "true", "yes", "y")

    async def _prepare(self):
        if hasattr(self, '_cached_pod_id'):
            return self._cached_repo, self._cached_pod_id, self._cached_location_id

        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)

        location_id: Optional[int] = None
        if self.location_lat is not None and self.location_long is not None:
            location_id = await repo.upsert_location_for_server(
                server_id=self.server_id,
                lat=self.location_lat,
                long=self.location_long,
                raw_json=self.location_metadata,
            )

        self._cached_repo = repo
        self._cached_pod_id = pod_id
        self._cached_location_id = location_id
        return repo, pod_id, location_id

    async def sync_songs(self, tables) -> int:
        repo, pod_id, location_id = await self._prepare()
        created_count = 0
        total_records = 0
        skipped_no_timestamp = 0
        skipped_wrong_field = 0
        skipped_no_value = 0
        duplicates = 0

        for table in tables:
            for record in table.records:
                total_records += 1
                timestamp = record.get_time()
                if timestamp is None:
                    skipped_no_timestamp += 1
                    continue

                field_name = record.values.get("_field") or record.values.get("field")
                if field_name != "songs":
                    skipped_wrong_field += 1
                    continue

                raw_value = record.get_value()
                if raw_value is None:
                    skipped_no_value += 1
                    continue

                value = str(raw_value)
                measurement = record.get_measurement()

                user_name = record.values.get("user")
                user_id = await repo._get_or_create_user_id(user_name, pod_id, timestamp)

                created = await repo._create_song_from_record(
                    timestamp=timestamp,
                    value=value,
                    pod_id=pod_id,
                    measurement=measurement,
                    user_id=user_id,
                    location_id=location_id,
                )
                if created is False:
                    duplicates += 1
                elif created is not None:
                    created_count += 1

        print(f"[INFO] songs[{self.server_id}] Influx records={total_records}, created={created_count}, duplicates={duplicates}, skipped_no_timestamp={skipped_no_timestamp}, skipped_wrong_field={skipped_wrong_field}, skipped_no_value={skipped_no_value}")
        print(f"[INFO] Synced {created_count} songs rows for server {self.server_id}")
        return created_count

    async def sync_sessions(self, tables) -> int:
        repo, pod_id, location_id = await self._prepare()
        created_count = 0
        total_records = 0
        skipped_no_timestamp = 0
        skipped_no_value = 0
        duplicates = 0

        for table in tables:
            for record in table.records:
                total_records += 1
                timestamp = record.get_time()
                if timestamp is None:
                    skipped_no_timestamp += 1
                    continue

                raw_value = record.get_value()
                if raw_value is None:
                    skipped_no_value += 1
                    continue

                value = str(raw_value)
                measurement = record.get_measurement()

                user_name = record.values.get("user")
                user_id = await repo._get_or_create_user_id(user_name, pod_id, timestamp)

                created = await repo._create_session_from_record(
                    timestamp=timestamp,
                    value=value,
                    pod_id=pod_id,
                    measurement=measurement,
                    user_id=user_id,
                    location_id=location_id,
                )
                if created is False:
                    duplicates += 1
                elif created is not None:
                    created_count += 1

        print(f"[INFO] session[{self.server_id}] Influx records={total_records}, created={created_count}, duplicates={duplicates}, skipped_no_timestamp={skipped_no_timestamp}, skipped_no_value={skipped_no_value}")
        print(f"[INFO] Synced {created_count} session rows for server {self.server_id}")
        return created_count

    async def sync_user_disclaimer(self, tables) -> int:
        repo, pod_id, location_id = await self._prepare()
        created_count = 0
        total_records = 0
        skipped_no_timestamp = 0
        skipped_no_value = 0
        duplicates = 0

        for table in tables:
            for record in table.records:
                total_records += 1
                timestamp = record.get_time()
                if timestamp is None:
                    skipped_no_timestamp += 1
                    continue

                raw_value = record.get_value()
                if raw_value is None:
                    skipped_no_value += 1
                    continue

                field_name = record.values.get("_field") or record.values.get("field")

                value = str(raw_value)
                measurement = record.get_measurement()

                user_name = record.values.get("user")
                user_id = await repo._get_or_create_user_id(user_name, pod_id, timestamp)

                created = await repo._create_user_disclaimer_from_record(
                    timestamp=timestamp,
                    field=field_name,
                    value=value,
                    pod_id=pod_id,
                    measurement=measurement,
                    user_id=user_id,
                    location_id=location_id,
                )
                if created is False:
                    duplicates += 1
                elif created is not None:
                    created_count += 1

        print(f"[INFO] user_disclaimer[{self.server_id}] Influx records={total_records}, created={created_count}, duplicates={duplicates}, skipped_no_timestamp={skipped_no_timestamp}, skipped_no_value={skipped_no_value}")
        print(f"[INFO] Synced {created_count} user_disclaimer rows for server {self.server_id}")
        return created_count

    async def sync_user_rating(self, tables) -> int:
        repo, pod_id, location_id = await self._prepare()
        created_count = 0
        total_records = 0
        skipped_no_timestamp = 0
        skipped_no_value = 0
        duplicates = 0

        for table in tables:
            for record in table.records:
                total_records += 1
                timestamp = record.get_time()
                if timestamp is None:
                    skipped_no_timestamp += 1
                    continue

                raw_value = record.get_value()
                if raw_value is None:
                    skipped_no_value += 1
                    continue

                field_name = record.values.get("_field") or record.values.get("field")

                value = str(raw_value)
                measurement = record.get_measurement()

                user_name = record.values.get("user")
                user_id = await repo._get_or_create_user_id(user_name, pod_id, timestamp)

                created = await repo._create_user_rating_from_record(
                    timestamp=timestamp,
                    field=field_name,
                    value=value,
                    pod_id=pod_id,
                    measurement=measurement,
                    user_id=user_id,
                    location_id=location_id,
                )
                if created is False:
                    duplicates += 1
                elif created is not None:
                    created_count += 1

        print(f"[INFO] user_rating[{self.server_id}] Influx records={total_records}, created={created_count}, duplicates={duplicates}, skipped_no_timestamp={skipped_no_timestamp}, skipped_no_value={skipped_no_value}")
        print(f"[INFO] Synced {created_count} user_rating rows for server {self.server_id}")
        return created_count

    async def sync_rating_energy(self, tables) -> int:
        repo, pod_id, location_id = await self._prepare()
        created_count = 0
        total_records = 0
        skipped_no_timestamp = 0
        skipped_no_value = 0
        duplicates = 0

        for table in tables:
            for record in table.records:
                total_records += 1
                timestamp = record.get_time()
                if timestamp is None:
                    skipped_no_timestamp += 1
                    continue

                raw_value = record.get_value()
                if raw_value is None:
                    skipped_no_value += 1
                    continue

                field_name = record.values.get("_field") or record.values.get("field")
                value = str(raw_value)
                measurement = record.get_measurement()

                user_name = record.values.get("user")
                user_id = await repo._get_or_create_user_id(user_name, pod_id, timestamp)

                created = await repo._create_rating_energy_from_record(
                    timestamp=timestamp,
                    field=field_name,
                    value=value,
                    pod_id=pod_id,
                    measurement=measurement,
                    user_id=user_id,
                    location_id=location_id,
                )
                if created is False:
                    duplicates += 1
                elif created is not None:
                    created_count += 1

        self.log.info(f"[INFO] rating_energy[{self.server_id}] Influx records={total_records}, created={created_count}, duplicates={duplicates}, skipped_no_timestamp={skipped_no_timestamp}, skipped_no_value={skipped_no_value}")
        return created_count

    async def sync_rating_pleasant(self, tables) -> int:
        repo, pod_id, location_id = await self._prepare()
        created_count = 0
        total_records = 0
        skipped_no_timestamp = 0
        skipped_no_value = 0
        duplicates = 0

        for table in tables:
            for record in table.records:
                total_records += 1
                timestamp = record.get_time()
                if timestamp is None:
                    skipped_no_timestamp += 1
                    continue

                raw_value = record.get_value()
                if raw_value is None:
                    skipped_no_value += 1
                    continue

                field_name = record.values.get("_field") or record.values.get("field")
                value = str(raw_value)
                measurement = record.get_measurement()

                user_name = record.values.get("user")
                user_id = await repo._get_or_create_user_id(user_name, pod_id, timestamp)

                created = await repo._create_rating_pleasant_from_record(
                    timestamp=timestamp,
                    field=field_name,
                    value=value,
                    pod_id=pod_id,
                    measurement=measurement,
                    user_id=user_id,
                    location_id=location_id,
                )
                if created is False:
                    duplicates += 1
                elif created is not None:
                    created_count += 1

        self.log.info(f"[INFO] rating_pleasant[{self.server_id}] Influx records={total_records}, created={created_count}, duplicates={duplicates}, skipped_no_timestamp={skipped_no_timestamp}, skipped_no_value={skipped_no_value}")
        return created_count

    async def ensure_data_integrity(self, time_range: str = "0") -> Dict[str, Any]:
        """
        Ensure data integrity between InfluxDB and PostgreSQL.
        - Detect missing data
        - Remove duplicates
        - Fix inconsistencies
        
        Args:
            time_range: Time range for checking (default: all data)
            
        Returns:
            Dict containing check and fix results
        """
        results = {
            "status": "success",
            "checked_tables": {},
            "fixed_issues": 0,
            "details": {}
        }
        
        try:
            if not self.enable_dedup:
                self.log.info("[DEDUPE] PRISMA_DEDUP_ENABLED is false; skipping integrity checks")
                results["status"] = "skipped"
                return results

            # List of tables to check
            tables_to_check = [
                ("songs", self._check_songs_integrity),
                ("session", self._check_sessions_integrity),
                ("user_disclaimer", self._check_disclaimers_integrity),
                ("user_rating", self._check_ratings_integrity),
                ("rating_energy", self._check_rating_energy_integrity),
                ("rating_pleasant", self._check_rating_pleasant_integrity),
            ]
            
            # Check each table
            for table_name, check_func in tables_to_check:
                try:
                    result = await check_func(time_range)
                    results["checked_tables"][table_name] = result
                    if result.get("needs_fix", False):
                        results["fixed_issues"] += 1
                except Exception as e:
                    self.log.error(f"Error checking {table_name} integrity: {str(e)}")
                    results["checked_tables"][table_name] = {
                        "status": "error",
                        "error": str(e)
                    }
                    results["status"] = "partial_failure"
            
            return results
            
        except Exception as e:
            error_msg = f"Data integrity check failed: {str(e)}"
            self.log.error(error_msg)
            return {
                "status": "failed",
                "error": error_msg,
                "details": str(e)
            }

    async def _check_songs_integrity(self, time_range: str) -> Dict[str, Any]:
        """Check and fix songs data integrity."""
        self.log.info("Checking songs data integrity...")
        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)
        
        # 1. Get data from PostgreSQL
        pg_songs = await songs.prisma(self.client).find_many(
            where={"podId": pod_id},
            order={"timestamp": "asc"}
        )
        
        # 2. Calculate unique hash for each record
        pg_hashes = set()
        duplicates = []
        
        for song in pg_songs:
            # Create unique hash based on key data
            hash_data = f"{song.timestamp.isoformat()}-{song.podId}-{song.userId or ''}-{song.value or ''}-{song.measurement or ''}-{song.locationId or ''}"
            hash_obj = hashlib.md5(hash_data.encode()).hexdigest()
            
            if hash_obj in pg_hashes:
                duplicates.append({"id": song.id, "timestamp": song.timestamp})
            else:
                pg_hashes.add(hash_obj)
        
        # 3. Check for duplicates in InfluxDB
        # (Implement InfluxDB query according to your schema)
        
        # 4. Compare and fix inconsistencies
        fixed_issues = 0
        failed_deletions = []
        
        if duplicates:
            self.log.warning(f"Found {len(duplicates)} potential duplicates in songs table")
            
            # Sort by timestamp (oldest first) to keep the oldest data
            duplicates_sorted = sorted(duplicates, key=lambda x: x["timestamp"])
            
            ids_to_delete = [dup["id"] for dup in duplicates_sorted]
            
            # 1. Validate data before deletion
            valid_duplicates = []
            for dup_id in ids_to_delete:
                try:
                    # Verify if data is actually a duplicate
                    dup_data = await songs.prisma(self.client).find_unique(where={"id": dup_id})
                    if dup_data:
                        # Verify duplication criteria
                        is_duplicate = any(
                            d.timestamp == dup_data.timestamp
                            and getattr(d, "podId", None) == dup_data.podId
                            and getattr(d, "userId", None) == dup_data.userId
                            and getattr(d, "value", None) == dup_data.value
                            for d in pg_songs
                            if d.id != dup_id
                        )
                        if is_duplicate:
                            valid_duplicates.append(dup_id)
                except Exception as e:
                    self.log.error(f"Duplicate validation failed for ID {dup_id}: {str(e)}")
            
            if valid_duplicates:
                self.log.info(f"Validating {len(valid_duplicates)} duplicate records for deletion...")
                
                # 2. Create backup of data to be deleted (optional, can be enabled if needed)
                # backup_data = await self._backup_records("songs", valid_duplicates)
                
                # 3. Perform deletion in transaction
                try:
                    for dup_id in valid_duplicates:
                        try:
                            # Verify again before deleting
                            record = await songs.prisma(self.client).find_unique(where={"id": dup_id})
                            if record:
                                # Ensure record still exists in database
                                await songs.prisma(self.client).delete(where={"id": dup_id})
                                fixed_issues += 1
                                self.log.info(f"✅ Successfully deleted duplicate song ID: {dup_id}")
                            else:
                                self.log.warning(f"Data with ID {dup_id} not found, skipping...")
                        except Exception as e:
                            failed_deletions.append((dup_id, str(e)))
                            self.log.error(f"❌ Failed to delete duplicate ID {dup_id}: {str(e)}")
                            
                except Exception as e:
                    self.log.critical(f"❌ Critical error while deleting duplicates: {str(e)}")
                    # Rollback can be implemented here if using backup
                    # if backup_data:
                    #     await self._restore_from_backup(backup_data)
                    raise
            
            if failed_deletions:
                self.log.warning(f"Failed to delete {len(failed_deletions)} duplicate records")
                
            # 4. Verify after deletion
            remaining_duplicates = await self._verify_duplicates_after_cleanup("songs", pg_hashes)
            if remaining_duplicates:
                self.log.warning(f"Still found {len(remaining_duplicates)} duplicates after cleanup")
        
        return {
            "status": "checked",
            "postgres_count": len(pg_songs),
            "duplicates_found": len(duplicates),
            "duplicate_ids": [d["id"] for d in duplicates],
            "fixed_issues": fixed_issues,
            "needs_fix": len(duplicates) > 0
        }

    async def _check_sessions_integrity(self, time_range: str) -> Dict[str, Any]:
        """Check and fix sessions data integrity (remove duplicates)."""
        self.log.info("Checking sessions data integrity...")
        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)

        pg_sessions = await session.prisma(self.client).find_many(
            where={"podId": pod_id},
            order={"timestamp": "asc"},
        )

        pg_hashes: Set[str] = set()
        duplicates: List[Dict[str, Any]] = []

        # Use a hash based on timestamp + podId + userId + value + measurement
        for s in pg_sessions:
            hash_data = f"{s.timestamp.isoformat()}-{s.podId}-{s.userId or ''}-{s.value or ''}-{s.measurement or ''}-{s.locationId or ''}"
            hash_obj = hashlib.md5(hash_data.encode()).hexdigest()

            if hash_obj in pg_hashes:
                duplicates.append({"id": s.id, "timestamp": s.timestamp})
            else:
                pg_hashes.add(hash_obj)

        fixed_issues = 0
        failed_deletions: List[Tuple[int, str]] = []

        if duplicates:
            self.log.warning(f"Found {len(duplicates)} potential duplicates in session table")

            duplicates_sorted = sorted(duplicates, key=lambda x: x["timestamp"])
            ids_to_delete = [dup["id"] for dup in duplicates_sorted]

            valid_duplicates: List[int] = []
            for dup_id in ids_to_delete:
                try:
                    dup_data = await session.prisma(self.client).find_unique(where={"id": dup_id})
                    if dup_data:
                        is_duplicate = any(
                            d.timestamp == dup_data.timestamp
                            and getattr(d, "podId", None) == dup_data.podId
                            and getattr(d, "userId", None) == dup_data.userId
                            and getattr(d, "value", None) == dup_data.value
                            and getattr(d, "measurement", None) == dup_data.measurement
                            for d in pg_sessions
                            if d.id != dup_id
                        )
                        if is_duplicate:
                            valid_duplicates.append(dup_id)
                except Exception as e:
                    self.log.error(f"Duplicate validation failed for session ID {dup_id}: {str(e)}")

            if valid_duplicates:
                self.log.info(f"Validating {len(valid_duplicates)} duplicate session records for deletion...")
                try:
                    for dup_id in valid_duplicates:
                        try:
                            record = await session.prisma(self.client).find_unique(where={"id": dup_id})
                            if record:
                                await session.prisma(self.client).delete(where={"id": dup_id})
                                fixed_issues += 1
                                self.log.info(f"✅ Successfully deleted duplicate session ID: {dup_id}")
                            else:
                                self.log.warning(f"Session with ID {dup_id} not found, skipping...")
                        except Exception as e:
                            failed_deletions.append((dup_id, str(e)))
                            self.log.error(f"❌ Failed to delete duplicate session ID {dup_id}: {str(e)}")
                except Exception as e:
                    self.log.critical(f"❌ Critical error while deleting session duplicates: {str(e)}")
                    raise

            if failed_deletions:
                self.log.warning(f"Failed to delete {len(failed_deletions)} duplicate session records")

        return {
            "status": "checked",
            "postgres_count": len(pg_sessions),
            "duplicates_found": len(duplicates),
            "duplicate_ids": [d["id"] for d in duplicates],
            "fixed_issues": fixed_issues,
            "needs_fix": len(duplicates) > 0,
        }

    async def _check_disclaimers_integrity(self, time_range: str) -> Dict[str, Any]:
        """Check and fix user_disclaimer data integrity (remove duplicates)."""
        self.log.info("Checking user_disclaimers data integrity...")
        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)

        pg_disclaimers = await user_disclaimer.prisma(self.client).find_many(
            where={"podId": pod_id},
            order={"timestamp": "asc"},
        )

        pg_hashes: Set[str] = set()
        duplicates: List[Dict[str, Any]] = []

        for d in pg_disclaimers:
            hash_data = f"{d.timestamp.isoformat()}-{d.podId}-{d.userId or ''}-{d.field or ''}-{d.value or ''}-{d.measurement or ''}-{d.locationId or ''}"
            hash_obj = hashlib.md5(hash_data.encode()).hexdigest()

            if hash_obj in pg_hashes:
                duplicates.append({"id": d.id, "timestamp": d.timestamp})
            else:
                pg_hashes.add(hash_obj)

        fixed_issues = 0
        failed_deletions: List[Tuple[int, str]] = []

        if duplicates:
            self.log.warning(f"Found {len(duplicates)} potential duplicates in user_disclaimer table")

            duplicates_sorted = sorted(duplicates, key=lambda x: x["timestamp"])
            ids_to_delete = [dup["id"] for dup in duplicates_sorted]

            valid_duplicates: List[int] = []
            for dup_id in ids_to_delete:
                try:
                    dup_data = await user_disclaimer.prisma(self.client).find_unique(where={"id": dup_id})
                    if dup_data:
                        is_duplicate = any(
                            d.timestamp == dup_data.timestamp
                            and getattr(d, "podId", None) == dup_data.podId
                            and getattr(d, "userId", None) == dup_data.userId
                            and getattr(d, "field", None) == dup_data.field
                            and getattr(d, "value", None) == dup_data.value
                            and getattr(d, "measurement", None) == dup_data.measurement
                            for d in pg_disclaimers
                            if d.id != dup_id
                        )
                        if is_duplicate:
                            valid_duplicates.append(dup_id)
                except Exception as e:
                    self.log.error(f"Duplicate validation failed for user_disclaimer ID {dup_id}: {str(e)}")

            if valid_duplicates:
                self.log.info(f"Validating {len(valid_duplicates)} duplicate user_disclaimer records for deletion...")
                try:
                    for dup_id in valid_duplicates:
                        try:
                            record = await user_disclaimer.prisma(self.client).find_unique(where={"id": dup_id})
                            if record:
                                await user_disclaimer.prisma(self.client).delete(where={"id": dup_id})
                                fixed_issues += 1
                                self.log.info(f"✅ Successfully deleted duplicate user_disclaimer ID: {dup_id}")
                            else:
                                self.log.warning(f"User_disclaimer with ID {dup_id} not found, skipping...")
                        except Exception as e:
                            failed_deletions.append((dup_id, str(e)))
                            self.log.error(f"❌ Failed to delete duplicate user_disclaimer ID {dup_id}: {str(e)}")
                except Exception as e:
                    self.log.critical(f"❌ Critical error while deleting user_disclaimer duplicates: {str(e)}")
                    raise

            if failed_deletions:
                self.log.warning(f"Failed to delete {len(failed_deletions)} duplicate user_disclaimer records")

        return {
            "status": "checked",
            "postgres_count": len(pg_disclaimers),
            "duplicates_found": len(duplicates),
            "duplicate_ids": [d["id"] for d in duplicates],
            "fixed_issues": fixed_issues,
            "needs_fix": len(duplicates) > 0,
        }

    async def _check_ratings_integrity(self, time_range: str) -> Dict[str, Any]:
        """Check and fix user_rating data integrity (remove duplicates)."""
        self.log.info("Checking user_ratings data integrity...")
        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)

        pg_ratings = await user_rating.prisma(self.client).find_many(
            where={"podId": pod_id},
            order={"timestamp": "asc"},
        )

        pg_hashes: Set[str] = set()
        duplicates: List[Dict[str, Any]] = []

        for r in pg_ratings:
            hash_data = f"{r.timestamp.isoformat()}-{r.podId}-{r.userId or ''}-{r.field or ''}-{r.value or ''}-{r.measurement or ''}-{r.locationId or ''}"
            hash_obj = hashlib.md5(hash_data.encode()).hexdigest()

            if hash_obj in pg_hashes:
                duplicates.append({"id": r.id, "timestamp": r.timestamp})
            else:
                pg_hashes.add(hash_obj)

        fixed_issues = 0
        failed_deletions: List[Tuple[int, str]] = []

        if duplicates:
            self.log.warning(f"Found {len(duplicates)} potential duplicates in user_rating table")

            duplicates_sorted = sorted(duplicates, key=lambda x: x["timestamp"])
            ids_to_delete = [dup["id"] for dup in duplicates_sorted]

            valid_duplicates: List[int] = []
            for dup_id in ids_to_delete:
                try:
                    dup_data = await user_rating.prisma(self.client).find_unique(where={"id": dup_id})
                    if dup_data:
                        is_duplicate = any(
                            d.timestamp == dup_data.timestamp
                            and getattr(d, "podId", None) == dup_data.podId
                            and getattr(d, "userId", None) == dup_data.userId
                            and getattr(d, "field", None) == dup_data.field
                            and getattr(d, "value", None) == dup_data.value
                            and getattr(d, "measurement", None) == dup_data.measurement
                            for d in pg_ratings
                            if d.id != dup_id
                        )
                        if is_duplicate:
                            valid_duplicates.append(dup_id)
                except Exception as e:
                    self.log.error(f"Duplicate validation failed for user_rating ID {dup_id}: {str(e)}")

            if valid_duplicates:
                self.log.info(f"Validating {len(valid_duplicates)} duplicate user_rating records for deletion...")
                try:
                    for dup_id in valid_duplicates:
                        try:
                            record = await user_rating.prisma(self.client).find_unique(where={"id": dup_id})
                            if record:
                                await user_rating.prisma(self.client).delete(where={"id": dup_id})
                                fixed_issues += 1
                                self.log.info(f"✅ Successfully deleted duplicate user_rating ID: {dup_id}")
                            else:
                                self.log.warning(f"User_rating with ID {dup_id} not found, skipping...")
                        except Exception as e:
                            failed_deletions.append((dup_id, str(e)))
                            self.log.error(f"❌ Failed to delete duplicate user_rating ID {dup_id}: {str(e)}")
                except Exception as e:
                    self.log.critical(f"❌ Critical error while deleting user_rating duplicates: {str(e)}")
                    raise

            if failed_deletions:
                self.log.warning(f"Failed to delete {len(failed_deletions)} duplicate user_rating records")

        return {
            "status": "checked",
            "postgres_count": len(pg_ratings),
            "duplicates_found": len(duplicates),
            "duplicate_ids": [d["id"] for d in duplicates],
            "fixed_issues": fixed_issues,
            "needs_fix": len(duplicates) > 0,
        }

    async def _check_rating_energy_integrity(self, time_range: str) -> Dict[str, Any]:
        """Check and fix rating_energy data integrity (remove duplicates)."""
        self.log.info("Checking rating_energy data integrity...")
        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)

        pg_records = await rating_energy.prisma(self.client).find_many(
            where={"podId": pod_id},
            order={"timestamp": "asc"},
        )

        pg_hashes: Set[str] = set()
        duplicates: List[Dict[str, Any]] = []

        for r in pg_records:
            hash_data = f"{r.timestamp.isoformat()}-{r.podId}-{r.userId or ''}-{r.field or ''}-{r.value or ''}-{r.measurement or ''}-{r.locationId or ''}"
            hash_obj = hashlib.md5(hash_data.encode()).hexdigest()
            if hash_obj in pg_hashes:
                duplicates.append({"id": r.id, "timestamp": r.timestamp})
            else:
                pg_hashes.add(hash_obj)

        fixed_issues = 0
        failed_deletions: List[Tuple[int, str]] = []

        if duplicates:
            self.log.warning(f"Found {len(duplicates)} potential duplicates in rating_energy table")
            duplicates_sorted = sorted(duplicates, key=lambda x: x["timestamp"])
            ids_to_delete = [dup["id"] for dup in duplicates_sorted]

            valid_duplicates: List[int] = []
            for dup_id in ids_to_delete:
                try:
                    dup_data = await rating_energy.prisma(self.client).find_unique(where={"id": dup_id})
                    if dup_data:
                        is_duplicate = any(
                            d.timestamp == dup_data.timestamp
                            and getattr(d, "podId", None) == dup_data.podId
                            and getattr(d, "userId", None) == dup_data.userId
                            and getattr(d, "field", None) == dup_data.field
                            and getattr(d, "value", None) == dup_data.value
                            and getattr(d, "measurement", None) == dup_data.measurement
                            and getattr(d, "locationId", None) == dup_data.locationId
                            for d in pg_records
                            if d.id != dup_id
                        )
                        if is_duplicate:
                            valid_duplicates.append(dup_id)
                except Exception as e:
                    self.log.error(f"Duplicate validation failed for rating_energy ID {dup_id}: {str(e)}")

            if valid_duplicates:
                try:
                    for dup_id in valid_duplicates:
                        try:
                            record = await rating_energy.prisma(self.client).find_unique(where={"id": dup_id})
                            if record:
                                await rating_energy.prisma(self.client).delete(where={"id": dup_id})
                                fixed_issues += 1
                                self.log.info(f"✅ Successfully deleted duplicate rating_energy ID: {dup_id}")
                            else:
                                self.log.warning(f"rating_energy with ID {dup_id} not found, skipping...")
                        except Exception as e:
                            failed_deletions.append((dup_id, str(e)))
                            self.log.error(f"❌ Failed to delete duplicate rating_energy ID {dup_id}: {str(e)}")
                except Exception as e:
                    self.log.critical(f"❌ Critical error while deleting rating_energy duplicates: {str(e)}")
                    raise

            if failed_deletions:
                self.log.warning(f"Failed to delete {len(failed_deletions)} duplicate rating_energy records")

        return {
            "status": "checked",
            "postgres_count": len(pg_records),
            "duplicates_found": len(duplicates),
            "duplicate_ids": [d["id"] for d in duplicates],
            "fixed_issues": fixed_issues,
            "needs_fix": len(duplicates) > 0,
        }

    async def _check_rating_pleasant_integrity(self, time_range: str) -> Dict[str, Any]:
        """Check and fix rating_pleasant data integrity (remove duplicates)."""
        self.log.info("Checking rating_pleasant data integrity...")
        repo = InfluxEventRepository(self.client)
        pod_id = await repo._get_or_create_pod_id(self.server_id)

        pg_records = await rating_pleasant.prisma(self.client).find_many(
            where={"podId": pod_id},
            order={"timestamp": "asc"},
        )

        pg_hashes: Set[str] = set()
        duplicates: List[Dict[str, Any]] = []

        for r in pg_records:
            hash_data = f"{r.timestamp.isoformat()}-{r.podId}-{r.userId or ''}-{r.field or ''}-{r.value or ''}-{r.measurement or ''}-{r.locationId or ''}"
            hash_obj = hashlib.md5(hash_data.encode()).hexdigest()
            if hash_obj in pg_hashes:
                duplicates.append({"id": r.id, "timestamp": r.timestamp})
            else:
                pg_hashes.add(hash_obj)

        fixed_issues = 0
        failed_deletions: List[Tuple[int, str]] = []

        if duplicates:
            self.log.warning(f"Found {len(duplicates)} potential duplicates in rating_pleasant table")
            duplicates_sorted = sorted(duplicates, key=lambda x: x["timestamp"])
            ids_to_delete = [dup["id"] for dup in duplicates_sorted]

            valid_duplicates: List[int] = []
            for dup_id in ids_to_delete:
                try:
                    dup_data = await rating_pleasant.prisma(self.client).find_unique(where={"id": dup_id})
                    if dup_data:
                        is_duplicate = any(
                            d.timestamp == dup_data.timestamp
                            and getattr(d, "podId", None) == dup_data.podId
                            and getattr(d, "userId", None) == dup_data.userId
                            and getattr(d, "field", None) == dup_data.field
                            and getattr(d, "value", None) == dup_data.value
                            and getattr(d, "measurement", None) == dup_data.measurement
                            and getattr(d, "locationId", None) == dup_data.locationId
                            for d in pg_records
                            if d.id != dup_id
                        )
                        if is_duplicate:
                            valid_duplicates.append(dup_id)
                except Exception as e:
                    self.log.error(f"Duplicate validation failed for rating_pleasant ID {dup_id}: {str(e)}")

            if valid_duplicates:
                try:
                    for dup_id in valid_duplicates:
                        try:
                            record = await rating_pleasant.prisma(self.client).find_unique(where={"id": dup_id})
                            if record:
                                await rating_pleasant.prisma(self.client).delete(where={"id": dup_id})
                                fixed_issues += 1
                                self.log.info(f"✅ Successfully deleted duplicate rating_pleasant ID: {dup_id}")
                            else:
                                self.log.warning(f"rating_pleasant with ID {dup_id} not found, skipping...")
                        except Exception as e:
                            failed_deletions.append((dup_id, str(e)))
                            self.log.error(f"❌ Failed to delete duplicate rating_pleasant ID {dup_id}: {str(e)}")
                except Exception as e:
                    self.log.critical(f"❌ Critical error while deleting rating_pleasant duplicates: {str(e)}")
                    raise

            if failed_deletions:
                self.log.warning(f"Failed to delete {len(failed_deletions)} duplicate rating_pleasant records")

        return {
            "status": "checked",
            "postgres_count": len(pg_records),
            "duplicates_found": len(duplicates),
            "duplicate_ids": [d["id"] for d in duplicates],
            "fixed_issues": fixed_issues,
            "needs_fix": len(duplicates) > 0,
        }

    async def verify_data_consistency(self, time_range: str = "-1h") -> Dict[str, Dict[str, Any]]:
        """
        Verify data consistency between InfluxDB and PostgreSQL.
        
        Args:
            time_range: Time range for checking (e.g., "-1h", "-24h")
            
        Returns:
            Dict containing verification results for each data type
        """
        results = {}
        
        # Get pod_id for this server
        pod_id = await self._get_pod_id()
        if not pod_id:
            self.log.error(f"Pod not found for server {self.server_id}")
            return {"error": f"Pod not found for server {self.server_id}"}
            
        # Check each data type
        results['songs'] = await self._verify_songs_consistency(pod_id, time_range)
        results['sessions'] = await self._verify_sessions_consistency(pod_id, time_range)
        results['user_disclaimers'] = await self._verify_user_disclaimers_consistency(pod_id, time_range)
        results['user_ratings'] = await self._verify_user_ratings_consistency(pod_id, time_range)
        
        return results
    
    async def _get_pod_id(self) -> Optional[int]:
        """Helper method to get pod_id for current server."""
        try:
            pod_record = await pod.prisma(self.client).find_first(
                where={"code": self.server_id}
            )
            return pod_record.id if pod_record else None
        except Exception as e:
            self.log.error(f"Failed to get pod_id for {self.server_id}: {str(e)}")
            return None
    
    async def _verify_songs_consistency(self, pod_id: int, time_range: str) -> Dict[str, Any]:
        """Verify songs data consistency between InfluxDB and PostgreSQL."""
        try:
            # Get count from PostgreSQL
            pg_count = await songs.prisma(self.client).count(
                where={"podId": pod_id}
            )
            
            # Get count from InfluxDB
            # This is an example - adjust according to your InfluxDB implementation
            influx_count = 0  # Replace with actual InfluxDB query
            
            return {
                "postgres_count": pg_count,
                "influx_count": influx_count,
                "consistent": pg_count == influx_count,
                "diff": abs(pg_count - influx_count) if pg_count != influx_count else 0
            }
            
        except Exception as e:
            self.log.error(f"Failed to verify songs consistency: {str(e)}")
            return {"error": str(e)}
    
    # Similar implementation for other verification methods
    async def _verify_sessions_consistency(self, pod_id: int, time_range: str) -> Dict[str, Any]:
        return {"status": "not_implemented"}
        
    async def _verify_user_disclaimers_consistency(self, pod_id: int, time_range: str) -> Dict[str, Any]:
        return {"status": "not_implemented"}
        
    async def _verify_user_ratings_consistency(self, pod_id: int, time_range: str) -> Dict[str, Any]:
        return {"status": "not_implemented"}
        
    async def _verify_duplicates_after_cleanup(self, table_name: str, existing_hashes: Set[str]) -> List[Dict[str, Any]]:
        """
        Verify if there are still duplicates after cleanup process.
        
        Args:
            table_name: Table name to verify
            existing_hashes: Set of hashes that existed before cleanup
            
        Returns:
            List of remaining duplicate data
        """
        if table_name != "songs":
            self.log.warning(f"Duplicate verification for table {table_name} is not implemented yet")
            return []
            
        try:
            # Get latest data from database
            repo = InfluxEventRepository(self.client)
            pod_id = await repo._get_or_create_pod_id(self.server_id)
            
            pg_songs = await songs.prisma(self.client).find_many(
                where={"podId": pod_id},
                order={"timestamp": "asc"}
            )
            
            # Check for duplicates
            current_hashes = set()
            remaining_duplicates = []
            
            for song in pg_songs:
                hash_data = f"{song.timestamp.isoformat()}-{song.podId}-{song.userId or ''}-{song.value or ''}-{song.measurement or ''}-{song.locationId or ''}"
                hash_obj = hashlib.md5(hash_data.encode()).hexdigest()
                
                if hash_obj in current_hashes:
                    remaining_duplicates.append({
                        "id": song.id,
                        "timestamp": song.timestamp,
                        "podId": song.podId,
                        "userId": song.userId,
                        "value": song.value
                    })
                else:
                    current_hashes.add(hash_obj)
            
            return remaining_duplicates
            
        except Exception as e:
            self.log.error(f"Failed to verify duplicates after cleanup: {str(e)}")
            return []

