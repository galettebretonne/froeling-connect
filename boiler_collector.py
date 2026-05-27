#!/usr/bin/env python3
"""Periodic Froeling boiler data collector for InfluxDB + Grafana.

Usage:
    cp .env.example .env    # fill in your credentials
    python boiler_collector.py

Environment variables:
    FROELING_USERNAME       Email for Froeling Connect
    FROELING_PASSWORD       Password
    FROELING_TOKEN          Optional existing token
    INFLUXDB_URL            http://localhost:8086
    INFLUXDB_TOKEN          InfluxDB API token
    INFLUXDB_ORG            Organisation name
    INFLUXDB_BUCKET         Bucket name
    COLLECTOR_INTERVAL      Polling interval in seconds (default: 300)
"""

import asyncio
import logging
import os
import signal
import sys

from dotenv import load_dotenv

from froeling import Froeling
from froeling.collectors import InfluxDBCollector

load_dotenv()

INTERVAL = int(os.getenv('COLLECTOR_INTERVAL', '300'))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    datefmt='%Y-%m-%dT%H:%M:%S',
)
_LOGGER = logging.getLogger('boiler_collector')


def _required(name: str) -> str:
    val = os.getenv(name)
    if not val:
        _LOGGER.error('Missing required env var: %s', name)
        sys.exit(1)
    return val


async def collect_once(
    froeling_creds: dict,
    influx_cfg: dict,
) -> int:
    """Run one collection cycle and return the number of points written."""
    async with Froeling(**froeling_creds) as client:
        collector = InfluxDBCollector(
            influxdb_url=influx_cfg['url'],
            influxdb_token=influx_cfg['token'],
            influxdb_org=influx_cfg['org'],
            influxdb_bucket=influx_cfg['bucket'],
            froeling_client=client,
        )
        return await collector.collect_and_write()


async def main_loop() -> None:
    froeling_creds = {
        'username': os.getenv('FROELING_USERNAME'),
        'password': os.getenv('FROELING_PASSWORD'),
        'token': os.getenv('FROELING_TOKEN'),
        'auto_reauth': True,
        'language': 'fr',
    }
    influx_cfg = {
        'url': _required('INFLUXDB_URL'),
        'token': _required('INFLUXDB_TOKEN'),
        'org': _required('INFLUXDB_ORG'),
        'bucket': _required('INFLUXDB_BUCKET'),
    }

    _LOGGER.info(
        'Starting collector (interval=%ds). Press Ctrl+C to stop.',
        INTERVAL,
    )

    shutdown = asyncio.Event()

    def _signal_handler() -> None:
        _LOGGER.info('Shutting down...')
        shutdown.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _signal_handler)

    while not shutdown.is_set():
        try:
            count = await collect_once(froeling_creds, influx_cfg)
            _LOGGER.info('Collection cycle complete: %d points written.', count)
        except Exception:
            _LOGGER.exception('Collection cycle failed')

        try:
            await asyncio.wait_for(
                shutdown.wait(),
                timeout=INTERVAL,
            )
            break
        except TimeoutError:
            pass

    _LOGGER.info('Collector stopped.')


def main() -> None:
    asyncio.run(main_loop())


if __name__ == '__main__':
    main()
