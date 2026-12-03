from asyncio import gather
from datetime import datetime
from json import loads
from re import search
from typing import Any

import polars as pl

from iranetf.sites._lib import (
    BaseSite,
    LiveNAVPS,
    _get,
    reg_no_from_home_info,
)


# Uses api/v2/ path instead of api/v1/
class MabnaDP2(BaseSite):
    def __init__(self, url: str, portfolio_id: str = '1') -> None:
        assert portfolio_id
        super().__init__(url, portfolio_id=portfolio_id)

    async def _home_info(self) -> dict:
        d = {}
        html = await self._home()
        m = search(
            r'(\d+)\s*\u0646\u0632\u062f \u0633\u0627\u0632\u0645\u0627\u0646 '
            r'\u0628\u0648\u0631\u0633'
            r'|'
            r'\u0634\u0645\u0627\u0631\u0647 \u062b\u0628\u062a '
            r'\u0646\u0632\u062f \u0633\u0627\u0632\u0645\u0627\u0646 '
            r'\u0628\u0648\u0631\u0633 \u0648 \u0627\u0648\u0631\u0627\u0642 '
            r'\u0628\u0647\u0627\u062f\u0627\u0631\s*(\d+)',
            html,
        )
        if m is not None:
            d['seo_reg_no'] = m[1] or m[2]
        return d

    reg_no = reg_no_from_home_info

    async def _json(self, path: str, **kwa: Any) -> Any:
        params: dict | None = kwa.get('params')
        if params is None:
            kwa['params'] = {'portfolio_id': self.portfolio_id}
        else:
            params.setdefault('portfolio_id', self.portfolio_id)

        return await super()._json(f'api/v2/public/fund/{path}', **kwa)

    async def live_navps(self) -> LiveNAVPS:
        data = (await self._json('etf/navps/latest'))['data']
        data['datetime'] = datetime.fromisoformat(
            data.pop('date_time')
        ).replace(tzinfo=None)
        data['creation'] = data.pop('purchase_price')
        data['redemption'] = data.pop('redemption_price')
        return data

    @staticmethod
    def _chart_df(j: dict) -> pl.LazyFrame:
        """
        Builds a LazyFrame pipeline directly from incoming dictionary payload sequences.
        Uses infer_schema_length=None to ensure schema safety across all rows.
        """
        return (
            pl.LazyFrame(j['data'], infer_schema_length=None)
            .with_columns(
                pl.col('date_time')
                .str.to_datetime(time_zone='UTC', time_unit='ns')
                .dt.convert_time_zone('Asia/Tehran')
            )
            .with_columns(
                pl.col('date_time').cast(pl.Date).alias('date'),
            )
        )

    async def navps_history(self) -> pl.LazyFrame:
        j = await self._json('chart')
        return self._chart_df(j).rename(
            {
                'redemption_price': 'redemption',
                'statistical_value': 'statistical',
                'purchase_price': 'creation',
            }
        )

    async def assets_history(self) -> pl.LazyFrame:
        j = await self._json('navps/assets-chart')
        return self._chart_df(j)

    _aa_keys = {
        'اوراق',
        'پنج سهم با بیشترین وزن',
        'پنج ورقه بهادار با بیشترین وزن',
        'سایر اوراق',
        'سایر دارایی ها',
        'سایر دارایی\u200cها',
        'سایر سهام',
        'سایر',
        'سپرده بانکی',
        'سهام',
        'صندوق های سرمایه گذاری',
        'گواهی سپرده کالایی',
        'وجه نقد',
    }

    async def asset_allocation(self) -> dict:
        assets: list[dict] = (await self._json('assets-classification'))[
            'data'
        ]['assets']
        d = {i['title']: i['percentage'] for i in assets}
        self._check_aa_keys(d)
        return d

    async def cash(self) -> float:
        aa = await self.asset_allocation()
        g = aa.get
        return (
            sum(g(k, 0.0) for k in ('اوراق', 'وجه نقد', 'سپرده بانکی')) / 100.0
        )

    async def home_data(self) -> dict:
        html = await (await _get(self.url)).text()
        return {
            '__REACT_QUERY_STATE__': loads(
                loads(
                    html.rpartition('window.__REACT_QUERY_STATE__ = ')[
                        2
                    ].partition(';\n')[0]
                )
            ),
            '__REACT_REDUX_STATE__': loads(
                loads(
                    html.rpartition('window.__REACT_REDUX_STATE__ = ')[
                        2
                    ].partition(';\n')[0]
                )
            ),
            '__ENV__': loads(
                loads(
                    html.rpartition('window.__ENV__ = ')[2].partition('\n')[0]
                )
            ),
        }

    async def leverage(self) -> float:
        data, cash = await gather(self.home_data(), self.cash())
        genera_data = data['__REACT_REDUX_STATE__']['general']['data']
        if not genera_data['isLeverage']:
            return 1.0 - cash
        data: dict = data['__REACT_QUERY_STATE__']['queries'][9]['state'][
            'data'
        ]
        first = data[next(iter(data))]
        return (
            1.0
            + first['commonUnitRedemptionValueAmount']
            / first['preferredUnitRedemptionValueAmount']
        ) * (1.0 - cash)

    async def portfolios(self) -> dict[str, str]:
        portfolios = await self._json('portfolios')
        return {p['id']: p['name'] for p in portfolios['data']}
