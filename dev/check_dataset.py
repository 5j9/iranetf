from asyncio import run

import dev  # noqa: F401
from iranetf.dataset import check_dataset


async def main() -> None:
    await check_dataset(live=True)


run(main())
