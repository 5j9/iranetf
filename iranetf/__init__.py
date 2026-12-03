__version__ = '14.0.10.dev1'

from logging import getLogger as _get_logger
from typing import Unpack as _Unpack

from aiohttp import (
    ClientResponse as _ClientResponse,
)
from aiohutils.session import RequestOptions as _RequestOptions, SessionManager

session_manager = SessionManager()
logger = _get_logger(__name__)


ssl: bool = False  # as horrible as this is, many sites fail ssl verification


class RegNoError(KeyError):
    pass


async def _get(
    url: str,
    **kwargs: _Unpack[_RequestOptions],
) -> _ClientResponse:
    kwargs['ssl'] = ssl
    return await session_manager.request(method='get', url=url, **kwargs)
