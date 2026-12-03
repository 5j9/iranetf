from asyncio import as_completed, run
from collections import defaultdict

from aiohttp import ClientConnectorCertificateError

from iranetf.dataset import scan_dataset
from iranetf.sites import RayanHamafza, TadbirPardaz

ds = scan_dataset()


async def check_version(site: TadbirPardaz) -> tuple[TadbirPardaz, str]:
    version = await site.version()
    return (site, version)


versions = defaultdict(set)


async def main() -> None:
    # RayanHamafza does not have version
    sites = [
        s
        for s in ds.select('site').collect().to_series()
        if not isinstance(s, RayanHamafza)
    ]
    coros = [check_version(s) for s in sites]
    for future in as_completed(coros):
        try:
            site, version = await future
        except ClientConnectorCertificateError:
            continue
        versions[type(site).__name__].add(version)
        print(f'{version} on {site}')
    print(f'versions:\n{versions}')


run(main())
