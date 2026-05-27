"""InfluxDB collector for Froeling boiler data."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from influxdb_client import Point
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync

from froeling import Froeling
from froeling.datamodels import Component, Facility, Parameter


class InfluxDBCollector:
    """Fetch boiler data from Froeling and write it to InfluxDB.

    Usage::

        async with Froeling(username, password) as client:
            collector = InfluxDBCollector(
                influxdb_url="http://localhost:8086",
                influxdb_token="my-token",
                influxdb_org="my-org",
                influxdb_bucket="boiler",
                froeling_client=client,
            )
            points_written = await collector.collect_and_write()
    """

    def __init__(
        self,
        influxdb_url: str,
        influxdb_token: str,
        influxdb_org: str,
        influxdb_bucket: str,
        froeling_client: Froeling,
        logger: logging.Logger | None = None,
    ) -> None:
        self._influx_url = influxdb_url
        self._influx_token = influxdb_token
        self._influx_org = influxdb_org
        self._influx_bucket = influxdb_bucket
        self._client = froeling_client
        self._logger = logger or logging.getLogger(__name__)

    @asynccontextmanager
    async def _influx_session(self) -> AsyncIterator[InfluxDBClientAsync]:
        async with InfluxDBClientAsync(
            url=self._influx_url,
            token=self._influx_token,
            org=self._influx_org,
        ) as client:
            yield client

    async def collect_and_write(self) -> int:
        """Fetch all components and write their parameters to InfluxDB.

        Returns the number of points written.
        """
        facilities = await self._client.get_facilities()
        points: list[Point] = []

        for facility in facilities:
            try:
                components = await facility.get_components()
            except Exception as e:
                self._logger.error(
                    'Failed to get components for facility %s: %s',
                    facility.facility_id,
                    e,
                )
                continue

            for component in components:
                if not component:
                    continue
                try:
                    await component.update()
                except Exception as e:
                    self._logger.error(
                        'Failed to update component %s: %s',
                        component.component_id,
                        e,
                    )
                    continue
                points.extend(self._component_to_points(facility, component))

        if not points:
            self._logger.info('No data to write.')
            return 0

        async with self._influx_session() as influx:
            write_api = influx.write_api()
            await write_api.write(bucket=self._influx_bucket, record=points)

        self._logger.info('Wrote %d points to InfluxDB.', len(points))
        return len(points)

    def _component_to_points(
        self, facility: Facility, component: Component
    ) -> list[Point]:
        return [
            p
            for param in component.parameters.values()
            if (p := self._parameter_to_point(facility, component, param)) is not None
        ]

    def _parameter_to_point(
        self, facility: Facility, component: Component, param: Parameter
    ) -> Point | None:
        value = param.value
        if not value:
            return None

        point = (
            Point('boiler')
            .tag('facility_id', str(facility.facility_id))
            .tag('facility_name', facility.name or '')
            .tag('component_id', component.component_id)
            .tag('component_name', component.display_name or '')
            .tag('parameter_id', param.id)
            .tag('parameter_name', param.display_name or param.name or param.id)
            .tag('unit', param.unit or '')
        )

        numeric = self._to_number(value)
        if numeric is not None:
            point.field('value', numeric)
        else:
            point.field('value_string', value)

        return point

    @staticmethod
    def _to_number(value: str) -> float | None:
        """Try to convert a string to a float.

        Handles both ``1.5`` and ``1,5`` decimal separators.
        """
        cleaned = value.strip().replace(',', '.')
        try:
            return float(cleaned)
        except ValueError:
            return None
