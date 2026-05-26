import json
import traceback
import asyncio
import logging
from datetime import datetime, timedelta
from typing import Optional

from prisma.models import session, songs, user_disclaimer, user_rating, rating_energy, rating_pleasant

from prismaSync import (
    ENV_CONFIG,
    CENTRAL_MONITORING_KEY_TO_SERVER_ID,
    InfluxDBQuery,
    PrismaClientManager,
    InfluxEventRepository,
    InfluxPrismaSyncService,
)


log = logging.getLogger("prisma_sync")


async def async_main(client):
    try:
        server_ids = ENV_CONFIG.load()
        log.info("[DEBUG] CENTRAL_MONITORING_KEY_TO_SERVER_ID mapping:")
        for env_key, sid in sorted(CENTRAL_MONITORING_KEY_TO_SERVER_ID.items()):
            log.info(f"  {env_key} -> {sid}")

        async def _get_last_timestamp_for_model(Model, pod_code: str | None = None) -> Optional[datetime]:
            repo = InfluxEventRepository(client)
            pod_id: Optional[int] = None
            if pod_code is not None:
                pod_id = await repo._get_or_create_pod_id(pod_code)
            return await repo.get_last_timestamp_for_model(Model, pod_id=pod_id)

        def _to_flux_time_range(ts: Optional[datetime], label: str) -> str:
            if ts is not None:
                iso = ts.isoformat()
                if iso.endswith("+00:00"):
                    iso = iso.replace("+00:00", "Z")
                log.info(f"[INFO] Using dynamic time_range for {label} from Prisma last timestamp: {iso}")
                return iso
            log.info(f"[INFO] No Prisma {label} rows found, falling back to time_range=0")
            return "0"

        total_records = 0
        last_locations: dict[str, tuple[float, float, dict | None]] = {}
        remaining_gaps: dict[str, dict[str, timedelta]] = {
            "songs": {},
            "session": {},
            "user_disclaimer": {},
            "user_rating": {},
            "rating_energy": {},
            "rating_pleasant": {},
        }

        for sid in sorted(server_ids):
            log.info("\n" + "#" * 80)
            log.info(f"START QUERY FOR SERVER: {sid}".center(80))
            log.info("#" * 80)
            db_query = InfluxDBQuery(server_id=sid)
            try:
                db_query.load_environment()

                if not db_query.bucket:
                    log.info(f"[INFO] Skipping server {sid} because no bucket is configured.")
                    continue

                if db_query.connect():
                    last_song_ts_pg: Optional[datetime] = await _get_last_timestamp_for_model(songs, pod_code=sid)
                    last_session_ts_pg: Optional[datetime] = await _get_last_timestamp_for_model(session, pod_code=sid)
                    last_disclaimer_ts_pg: Optional[datetime] = await _get_last_timestamp_for_model(user_disclaimer, pod_code=sid)
                    last_rating_ts_pg: Optional[datetime] = await _get_last_timestamp_for_model(user_rating, pod_code=sid)
                    last_energy_ts_pg: Optional[datetime] = await _get_last_timestamp_for_model(rating_energy, pod_code=sid)
                    last_pleasant_ts_pg: Optional[datetime] = await _get_last_timestamp_for_model(rating_pleasant, pod_code=sid)

                    overlap = timedelta(minutes=5)
                    if last_song_ts_pg is not None:
                        last_song_ts_pg = last_song_ts_pg - overlap
                    if last_session_ts_pg is not None:
                        last_session_ts_pg = last_session_ts_pg - overlap
                    if last_disclaimer_ts_pg is not None:
                        last_disclaimer_ts_pg = last_disclaimer_ts_pg - overlap
                    if last_rating_ts_pg is not None:
                        last_rating_ts_pg = last_rating_ts_pg - overlap
                    if last_energy_ts_pg is not None:
                        last_energy_ts_pg = last_energy_ts_pg - overlap
                    if last_pleasant_ts_pg is not None:
                        last_pleasant_ts_pg = last_pleasant_ts_pg - overlap

                    dynamic_time_range_songs = _to_flux_time_range(last_song_ts_pg, f"songs (pod {sid})")
                    dynamic_time_range_session = _to_flux_time_range(last_session_ts_pg, f"session (pod {sid})")
                    dynamic_time_range_disclaimer = _to_flux_time_range(last_disclaimer_ts_pg, f"user_disclaimer (pod {sid})")
                    dynamic_time_range_rating = _to_flux_time_range(last_rating_ts_pg, f"user_rating (pod {sid})")
                    dynamic_time_range_energy = _to_flux_time_range(last_energy_ts_pg, f"rating_energy (pod {sid})")
                    dynamic_time_range_pleasant = _to_flux_time_range(last_pleasant_ts_pg, f"rating_pleasant (pod {sid})")

                    last_influx_songs_ts = db_query.get_last_timestamp(measurements=["songs"], time_range="0")
                    if last_influx_songs_ts is not None:
                        log.info(f"[INFO] Last Influx songs timestamp for {sid}: {last_influx_songs_ts}")
                    else:
                        log.warning(f"[WARNING] No Influx songs timestamp found for {sid} (no data)")

                    last_influx_session_ts = db_query.get_last_timestamp(measurements=["session"], time_range="0")
                    if last_influx_session_ts is not None:
                        log.info(f"[INFO] Last Influx session timestamp for {sid}: {last_influx_session_ts}")
                        if last_session_ts_pg is not None:
                            if last_influx_session_ts > last_session_ts_pg:
                                delta = last_influx_session_ts - last_session_ts_pg
                                log.info(f"[GAP] Influx session newer than Prisma session by {delta} for {sid}")
                            elif last_influx_session_ts < last_session_ts_pg:
                                log.warning(f"[WARNING] Prisma session timestamp is newer than Influx for {sid}; check data consistency")
                    else:
                        log.warning(f"[WARNING] No Influx session timestamp found for {sid} (no data)")

                    last_influx_disclaimer_ts = db_query.get_last_timestamp(measurements=["user_disclaimer"], time_range="0")
                    if last_influx_disclaimer_ts is not None:
                        log.info(f"[INFO] Last Influx user_disclaimer timestamp for {sid}: {last_influx_disclaimer_ts}")
                    else:
                        log.warning(f"[WARNING] No Influx user_disclaimer timestamp found for {sid} (no data)")

                    last_influx_rating_ts = db_query.get_last_timestamp(measurements=["user_rating"], time_range="0")
                    if last_influx_rating_ts is not None:
                        log.info(f"[INFO] Last Influx user_rating timestamp for {sid}: {last_influx_rating_ts}")
                    else:
                        log.warning(f"[WARNING] No Influx user_rating timestamp found for {sid} (no data)")

                    last_influx_energy_ts = db_query.get_last_timestamp(measurements=["rating_energy"], time_range="0")
                    if last_influx_energy_ts is not None:
                        log.info(f"[INFO] Last Influx rating_energy timestamp for {sid}: {last_influx_energy_ts}")
                    else:
                        log.warning(f"[WARNING] No Influx rating_energy timestamp found for {sid} (no data)")

                    last_influx_pleasant_ts = db_query.get_last_timestamp(measurements=["rating_pleasant"], time_range="0")
                    if last_influx_pleasant_ts is not None:
                        log.info(f"[INFO] Last Influx rating_pleasant timestamp for {sid}: {last_influx_pleasant_ts}")
                    else:
                        log.warning(f"[WARNING] No Influx rating_pleasant timestamp found for {sid} (no data)")

                    location_lat: float | None = None
                    location_long: float | None = None
                    location_metadata: dict | None = None

                    loc_tables = db_query.query_location(time_range=dynamic_time_range_songs)
                    if loc_tables is not None:
                        last_loc_record = None
                        last_loc_ts: datetime | None = None
                        for table in loc_tables:
                            for record in table.records:
                                ts = record.get_time()
                                if ts is None:
                                    continue
                                if last_loc_ts is None or ts > last_loc_ts:
                                    last_loc_ts = ts
                                    last_loc_record = record

                        if last_loc_record is not None:
                            raw_val = last_loc_record.get_value()
                            payload: dict | None = None
                            if isinstance(raw_val, str):
                                try:
                                    payload = json.loads(raw_val)
                                except Exception:
                                    payload = None
                            elif isinstance(raw_val, dict):
                                payload = raw_val

                            if isinstance(payload, dict):
                                lat = payload.get("lat")
                                lon = payload.get("long")
                                if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
                                    location_lat = float(lat)
                                    location_long = float(lon)
                                    location_metadata = payload
                                    last_locations[sid] = (location_lat, location_long, location_metadata)

                    if (location_lat is None or location_long is None) and sid in last_locations:
                        cached_lat, cached_long, cached_meta = last_locations[sid]
                        location_lat = cached_lat
                        location_long = cached_long
                        location_metadata = cached_meta

                    sync_service = InfluxPrismaSyncService(
                        server_id=sid,
                        location_lat=location_lat,
                        location_long=location_long,
                        location_metadata=location_metadata,
                        client=client,
                    )

                    song_tables = db_query.query_songs(time_range=dynamic_time_range_songs)
                    if song_tables is not None:
                        created_songs = await sync_service.sync_songs(song_tables)
                        total_records += created_songs
                        if created_songs > 0:
                            log.info(f"[SUCCESS] [{sid}] Synced {created_songs} songs records")
                        else:
                            log.warning(f"[WARNING] [{sid}] No new songs records synced.")

                        latest_pg_songs_after = await _get_last_timestamp_for_model(songs, pod_code=sid)
                        if last_influx_songs_ts is not None and latest_pg_songs_after is not None:
                            if last_influx_songs_ts > latest_pg_songs_after:
                                remaining_songs = last_influx_songs_ts - latest_pg_songs_after
                            else:
                                remaining_songs = timedelta(0)
                            remaining_gaps["songs"][sid] = remaining_songs

                    session_tables = db_query.query_session(time_range=dynamic_time_range_session)
                    if session_tables is not None:
                        created_sessions = await sync_service.sync_sessions(session_tables)
                        if created_sessions > 0:
                            log.info(f"[SUCCESS] [{sid}] Synced {created_sessions} session records")
                        else:
                            log.warning(f"[WARNING] [{sid}] No new session records synced.")

                        latest_pg_session_after = await _get_last_timestamp_for_model(session, pod_code=sid)
                        if last_influx_session_ts is not None and latest_pg_session_after is not None:
                            if last_influx_session_ts > latest_pg_session_after:
                                remaining_session = last_influx_session_ts - latest_pg_session_after
                            else:
                                remaining_session = timedelta(0)
                            remaining_gaps["session"][sid] = remaining_session

                    disclaimer_tables = db_query.query_user_disclaimer(time_range=dynamic_time_range_disclaimer)
                    if disclaimer_tables is not None:
                        created_disclaimers = await sync_service.sync_user_disclaimer(disclaimer_tables)
                        if created_disclaimers > 0:
                            log.info(f"[SUCCESS] [{sid}] Synced {created_disclaimers} user_disclaimer records")
                        else:
                            log.warning(f"[WARNING] [{sid}] No new user_disclaimer records synced.")

                        latest_pg_disclaimer_after = await _get_last_timestamp_for_model(user_disclaimer, pod_code=sid)
                        if last_influx_disclaimer_ts is not None and latest_pg_disclaimer_after is not None:
                            if last_influx_disclaimer_ts > latest_pg_disclaimer_after:
                                remaining_disclaimer = last_influx_disclaimer_ts - latest_pg_disclaimer_after
                            else:
                                remaining_disclaimer = timedelta(0)
                            remaining_gaps["user_disclaimer"][sid] = remaining_disclaimer

                    rating_tables = db_query.query_user_rating(time_range=dynamic_time_range_rating)
                    if rating_tables is not None:
                        created_ratings = await sync_service.sync_user_rating(rating_tables)
                        if created_ratings > 0:
                            log.info(f"[SUCCESS] [{sid}] Synced {created_ratings} user_rating records")
                        else:
                            log.warning(f"[WARNING] [{sid}] No new user_rating records synced.")

                        latest_pg_rating_after = await _get_last_timestamp_for_model(user_rating, pod_code=sid)
                        if last_influx_rating_ts is not None and latest_pg_rating_after is not None:
                            if last_influx_rating_ts > latest_pg_rating_after:
                                remaining_rating = last_influx_rating_ts - latest_pg_rating_after
                            else:
                                remaining_rating = timedelta(0)
                            remaining_gaps["user_rating"][sid] = remaining_rating

                    energy_tables = db_query.query_rating_energy(time_range=dynamic_time_range_energy)
                    if energy_tables is not None:
                        created_energy = await sync_service.sync_rating_energy(energy_tables)
                        if created_energy > 0:
                            log.info(f"[SUCCESS] [{sid}] Synced {created_energy} rating_energy records")
                        else:
                            log.warning(f"[WARNING] [{sid}] No new rating_energy records synced.")

                        latest_pg_energy_after = await _get_last_timestamp_for_model(rating_energy, pod_code=sid)
                        if last_influx_energy_ts is not None and latest_pg_energy_after is not None:
                            if last_influx_energy_ts > latest_pg_energy_after:
                                remaining_energy = last_influx_energy_ts - latest_pg_energy_after
                            else:
                                remaining_energy = timedelta(0)
                            remaining_gaps["rating_energy"][sid] = remaining_energy

                    pleasant_tables = db_query.query_rating_pleasant(time_range=dynamic_time_range_pleasant)
                    if pleasant_tables is not None:
                        created_pleasant = await sync_service.sync_rating_pleasant(pleasant_tables)
                        if created_pleasant > 0:
                            log.info(f"[SUCCESS] [{sid}] Synced {created_pleasant} rating_pleasant records")
                        else:
                            log.warning(f"[WARNING] [{sid}] No new rating_pleasant records synced.")

                        latest_pg_pleasant_after = await _get_last_timestamp_for_model(rating_pleasant, pod_code=sid)
                        if last_influx_pleasant_ts is not None and latest_pg_pleasant_after is not None:
                            if last_influx_pleasant_ts > latest_pg_pleasant_after:
                                remaining_pleasant = last_influx_pleasant_ts - latest_pg_pleasant_after
                            else:
                                remaining_pleasant = timedelta(0)
                            remaining_gaps["rating_pleasant"][sid] = remaining_pleasant

                    # After syncing all data types for this server, run integrity checks
                    try:
                        integrity_result = await sync_service.ensure_data_integrity()
                        log.info(f"[INTEGRITY] [{sid}] Prisma integrity check result: {json.dumps(integrity_result, default=str)}")
                    except Exception as ie:
                        log.error(f"[INTEGRITY] [{sid}] Integrity check failed: {ie}\n{traceback.format_exc()}")
                else:
                    log.error(f"[ERROR] Failed to connect for server_id={sid}")
            except Exception as e:
                log.error(f"[ERROR] ({sid}) {type(e).__name__}: {e}\n{traceback.format_exc()}")
            finally:
                db_query.close()

        log.info("\n" + "=" * 80)
        log.info(f"GLOBAL SUMMARY: Total records across all servers: {total_records}".center(80))
        log.info("=" * 80)

        log.info("\n[SUMMARY] Remaining gaps per measurement (Influx vs Prisma):")
        for label, gaps in remaining_gaps.items():
            if not gaps:
                log.info(f"  [{label}] no data or fully in sync.")
                continue

            log.info(f"  [{label}]")
            for sid, gap in sorted(gaps.items()):
                log.info(f"    - {sid}: {gap} behind")

            max_sid, max_gap = max(gaps.items(), key=lambda kv: kv[1])
            log.info(f"    Max: {max_gap} on server {max_sid}")

    except Exception as e:
        log.error(f"[ERROR] {type(e).__name__}: {e}\n{traceback.format_exc()}")
    finally:
        log.info("[INFO] Sync cycle completed")


def run_influx_postgres_sync_worker(stop_event=None, interval_seconds: float = 10.0) -> None:
    async def run_forever():
        manager = PrismaClientManager()
        client = await manager.connect()
        try:
            cycle = 1
            while True:
                if stop_event is not None and stop_event.is_set():
                    break

                start = datetime.now()
                log.info("\n" + "-" * 80)
                log.info(f"START SYNC CYCLE #{cycle} at {start.isoformat()}".center(80))
                log.info("-" * 80)

                await async_main(client)

                end = datetime.now()
                elapsed = (end - start).total_seconds()
                sleep_secs = max(0.0, interval_seconds - elapsed)
                log.info(f"[INFO] Cycle #{cycle} completed in {elapsed:.2f}s, sleeping {sleep_secs:.2f}s before next cycle")

                if stop_event is not None and stop_event.is_set():
                    log.info(f"[INFO] Stop flag set, exiting after cycle #{cycle}.")
                    break

                await asyncio.sleep(sleep_secs)
                cycle += 1
        finally:
            try:
                await manager.disconnect()
            except Exception:
                log.error(traceback.format_exc())
            log.info("[INFO] Worker stopped")

    asyncio.run(run_forever())
