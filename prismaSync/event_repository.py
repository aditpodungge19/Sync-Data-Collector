import logging
import traceback
from datetime import datetime
from typing import Any, Dict, Optional

from prisma import Json
from prisma.errors import UniqueViolationError
from prisma.models import location, pod, user, session, songs, user_disclaimer, user_rating, rating_energy, rating_pleasant


log = logging.getLogger(__name__)


class InfluxEventRepository:
    def __init__(self, client, cache_max_size: int = 10000, default_pod_code: str | None = None):
        self.client = client
        self._cache_max_size = cache_max_size
        self._default_pod_code: str | None = default_pod_code

    def _cache_put(self, cache: Dict, key: Any, value: Any):
        if key is None:
            return
        if len(cache) >= self._cache_max_size:
            cache.clear()
        cache[key] = value

    async def _get_or_create_user_id(self, user_name: str | None, pod_id: Optional[int], event_ts: datetime | None) -> Optional[int]:
        if not user_name:
            return None
        try:
            existing = await user.prisma(self.client).find_first(
                where={
                    "name": user_name,
                    "podId": pod_id,
                },
            )
            if existing is not None:
                return existing.id
            data: Dict[str, Any] = {
                "name": user_name,
                "podId": pod_id,
            }
            if event_ts is not None:
                data["timestamp"] = event_ts
            created = await user.prisma(self.client).create(
                data=data,
            )
            return created.id
        except UniqueViolationError:
            # Race: another coroutine created the same user between our find_first and create.
            # Re-fetch so we return the real id instead of None.
            existing = await user.prisma(self.client).find_first(
                where={"name": user_name, "podId": pod_id},
            )
            return existing.id if existing is not None else None
        except Exception:
            log.error(
                "Error _get_or_create_user_id(%s, pod_id=%s): %s",
                user_name,
                pod_id,
                traceback.format_exc(),
            )
            return None

    async def upsert_location_for_server(self, server_id: str, lat: float, long: float, raw_json: dict | None = None) -> Optional[int]:
        try:
            name = server_id
            loc_client = location.prisma(self.client)

            existing = await loc_client.find_first(where={"name": name})
            data: Dict[str, Any] = {
                "name": name,
                "latitude": lat,
                "longitude": long,
            }
            if raw_json is not None:
                data["metadata"] = Json(raw_json)

            if existing is not None:
                updated = await loc_client.update(
                    where={"id": existing.id},
                    data=data,
                )
                return updated.id

            created = await loc_client.create(data=data)
            return created.id
        except Exception:
            log.error(
                "Error upsert_location_for_server(%s): %s",
                server_id,
                traceback.format_exc(),
            )
            return None

    async def _get_or_create_pod_id(self, pod_code: str | None) -> Optional[int]:
        if not pod_code:
            return None
        try:
            existing = await pod.prisma(self.client).find_first(
                where={"code": pod_code},
            )
            if existing is not None:
                return existing.id
            created = await pod.prisma(self.client).create(
                data={
                    "code": pod_code,
                    "name": pod_code,
                },
            )
            return created.id
        except UniqueViolationError:
            existing = await pod.prisma(self.client).find_first(
                where={"code": pod_code},
            )
            return existing.id if existing is not None else None
        except Exception:
            log.error(
                "Error _get_or_create_pod_id(%s): %s",
                pod_code,
                traceback.format_exc(),
            )
            return None

    async def _get_or_create_location_id(self, location_name: str | None) -> Optional[int]:
        if not location_name:
            return None
        try:
            existing = await location.prisma(self.client).find_first(
                where={"name": location_name},
            )
            if existing is not None:
                return existing.id
            created = await location.prisma(self.client).create(
                data={"name": location_name},
            )
            return created.id
        except UniqueViolationError:
            existing = await location.prisma(self.client).find_first(
                where={"name": location_name},
            )
            return existing.id if existing is not None else None
        except Exception:
            log.error(
                "Error _get_or_create_location_id(%s): %s",
                location_name,
                traceback.format_exc(),
            )
            return None

    async def _create_if_not_exists(self, Model, where: Dict[str, Any], data: Dict[str, Any]):
        try:
            return await Model.prisma(self.client).create(data=data)
        except UniqueViolationError:
            return False
        except Exception:
            log.error(
                "Error _create_if_not_exists Model=%s where=%s: %s",
                getattr(Model, "__name__", str(Model)),
                where,
                traceback.format_exc(),
            )
            return None

    async def _create_session_from_record(self, timestamp, value, pod_id: Optional[int], measurement, user_id: Optional[int], location_id: Optional[int] = None):
        Model = session
        where = {
            "timestamp": timestamp,
            "measurement": measurement,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        data = {
            "timestamp": timestamp,
            "measurement": measurement,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        return await self._create_if_not_exists(Model, where, data)

    async def _create_song_from_record(self, timestamp, value, pod_id: Optional[int], measurement, user_id: Optional[int], location_id: Optional[int] = None):
        Model = songs
        where = {
            "timestamp": timestamp,
            "measurement": measurement,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        data = {
            "timestamp": timestamp,
            "measurement": measurement,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        return await self._create_if_not_exists(Model, where, data)

    async def _create_user_disclaimer_from_record(self, timestamp, field, value, pod_id: Optional[int], measurement, user_id: Optional[int], location_id: Optional[int] = None):
        Model = user_disclaimer
        where = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        data = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        return await self._create_if_not_exists(Model, where, data)

    async def _create_user_rating_from_record(self, timestamp, field, value, pod_id: Optional[int], measurement, user_id: Optional[int], location_id: Optional[int] = None):
        Model = user_rating
        where = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        data = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        return await self._create_if_not_exists(Model, where, data)

    async def _create_rating_energy_from_record(self, timestamp, field, value, pod_id: Optional[int], measurement, user_id: Optional[int], location_id: Optional[int] = None):
        Model = rating_energy
        where = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        data = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        return await self._create_if_not_exists(Model, where, data)

    async def _create_rating_pleasant_from_record(self, timestamp, field, value, pod_id: Optional[int], measurement, user_id: Optional[int], location_id: Optional[int] = None):
        Model = rating_pleasant
        where = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        data = {
            "timestamp": timestamp,
            "measurement": measurement,
            "field": field,
            "value": value,
            "userId": user_id,
            "podId": pod_id,
            "locationId": location_id,
        }
        return await self._create_if_not_exists(Model, where, data)

    async def get_last_timestamp_for_model(self, Model, pod_id: Optional[int] = None) -> Optional[datetime]:
        try:
            if pod_id is not None:
                row = await Model.prisma(self.client).find_first(
                    where={"podId": pod_id},
                    order={"timestamp": "desc"},
                )
            else:
                row = await Model.prisma(self.client).find_first(
                    order={"timestamp": "desc"},
                )
            return getattr(row, "timestamp", None) if row is not None else None
        except Exception:
            log.error(
                "Error get_last_timestamp_for_model(%s, pod_id=%s): %s",
                getattr(Model, "__name__", str(Model)),
                pod_id,
                traceback.format_exc(),
            )
            return None
