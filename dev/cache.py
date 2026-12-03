from asyncio import gather, run

from iranetf.dataset import scan_dataset

ds = scan_dataset()


async def main() -> None:
    ds['cash'] = await gather(  # type: ignore
        *[s.cash() for s in ds.select('site').collect().to_series()],
        return_exceptions=True,
    )


run(main())
print(ds)
