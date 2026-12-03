__version__ = '14.0.8.dev1'

from logging import getLogger as _get_logger

from aiohttp import (
    ClientResponse as _ClientResponse,
)
from aiohttp.typedefs import Query as _Query
from aiohutils.session import SessionManager

session_manager = SessionManager()
logger = _get_logger(__name__)


ssl: bool = False  # as horrible as this is, many sites fail ssl verification


class RegNoError(KeyError):
    pass


async def _get(
    url: str,
    params: _Query,
    cookies: dict | None = None,
) -> _ClientResponse:
    return await session_manager.request(
        'get', url, ssl=ssl, cookies=cookies, params=params
    )
