import asyncio
import httpx
import os
import polars as pl
import logging
import requests
import tenacity
import time
from zipfile import ZipFile
from tqdm.asyncio import tqdm
from typing import Literal, Optional, List, Dict, Any, Tuple
from dataclasses import dataclass
from datetime import datetime, timedelta

SPOT_SYMBOLS_URL = "https://api.kucoin.com/api/v1/symbols"
FUTURES_CONTRACTS_URL = "https://api-futures.kucoin.com/api/v1/contracts/active"


@dataclass
class Instrument:
    instId: str
    instType: str
    base: str
    quote: str


class KucoinDumper:
    _first_dates = {
        "klines": datetime(2025, 11, 20),
        "trades": datetime(2025, 11, 11),
        "fundingRates": datetime(2025, 8, 11),
    }

    @staticmethod
    def http_get_json(
                    url: str,
                    headers: Dict[str, str] = None,
                    timeout: int = 15,
                    max_retries: int = 3,
                    backoff_sec: float = 1.5) -> Tuple[int, Dict[str, Any]]:
        """
        发送 GET 请求并解析 JSON，带重试与指数退避。
        返回： (status_code, json_dict or {})
        """
        attempt = 0
        last_status = 0
        while attempt < max_retries:
            try:
                resp = requests.get(url, headers=headers or {}, timeout=timeout)
                last_status = resp.status_code
                if resp.status_code == 200:
                    return resp.status_code, resp.json()
                # 对于 429 / 5xx 做等待重试
                if resp.status_code in (429, 500, 502, 503, 504):
                    time.sleep(backoff_sec * (attempt + 1))
                else:
                    # 其他错误不再重试
                    break
            except requests.RequestException:
                time.sleep(backoff_sec * (attempt + 1))
            attempt += 1
        return last_status, {}
    
    @staticmethod
    def fetch_spot_symbols(
        base: Optional[str | List[str]] = None,
        quote: Optional[str | List[str]] = None,
    ) -> list[Instrument]:
        status, data = http_get_json(SPOT_SYMBOLS_URL)
        if status != 200 or "data" not in data:
            raise RuntimeError(f"拉取现货 symbols 失败，HTTP {status}")

        info = [
            Instrument(
                instId=item.get("symbol") or item.get("name"),
                instType="spot",
                base=item.get("baseCurrency"),
                quote=item.get("quoteCurrency"),
            )
            for item in data.get("data", [])
        ]
        if isinstance(base, str):
            base = [base]
        if isinstance(quote, str):
            quote = [quote]
        if base:
            info = [item for item in info if item.base in base]
        if quote:
            info = [item for item in info if item.quote in quote]

        return info
    
    @staticmethod
    def fetch_futures_contracts(
        base: Optional[str | List[str]] = None,
        quote: Optional[str | List[str]] = None,
    ) -> list[Instrument]:
        status, data = KucoinDumper.http_get_json(FUTURES_CONTRACTS_URL)
        if status != 200 or "data" not in data:
            raise RuntimeError(f"拉取合约 contracts 失败，HTTP {status}")


        info = [
            Instrument(
                instId=item.get("symbol"),
                instType="futures",
                base=item.get("baseCurrency") or item.get("baseSymbol"),
                quote=item.get("quoteCurrency") or item.get("quoteSymbol"),
            )
            for item in data.get("data", [])
        ]
        if isinstance(base, str):
            base = [base]
        if isinstance(quote, str):
            quote = [quote]
        if base:
            info = [item for item in info if item.base in base]
        if quote:
            info = [item for item in info if item.quote in quote]

        return info
    
    def __init__(
        self,
        inst_type: Literal["spot", "futures"],
        base: Optional[str] = None,
        quote: Optional[str] = None,
        save_dir: Optional[str] = None,
        chunk_size: int = 1024 * 16,
        redownload: bool = False,
    ):
        self._inst_type = inst_type

        if save_dir is None:
            self._save_dir = os.path.join("./data", self._inst_type)
        else:
            self._save_dir = os.path.join(save_dir, self._inst_type)

        if inst_type == "spot":
            self._info = KucoinDumper.fetch_spot_symbols(base, quote)
        elif inst_type == "futures":
            self._info = KucoinDumper.fetch_futures_contracts(base, quote)

        self._logger = logging.getLogger(self.__class__.__name__)
        self._chunk_size = chunk_size
        self._redownload = redownload
        self._freqs = ("1m", "5m", "15m", "1h", "8h", "12h", "1d")

    
    def _get_start(self, inst: Instrument, inst_type: str) -> datetime:
        return self._first_dates[inst_type]

    def _get_end(self) -> datetime:
        return datetime.now() - timedelta(days=3)

    def _generate_dates(
        self,
        start: datetime,
        end: datetime,
        all_daily: bool = False,
    ) -> list[datetime]:
        daily_dates = []
        current = start
        now = datetime.now()

        while current <= end:
                daily_dates.append(current)
                current = current + timedelta(days=1)
        return daily_dates

    
    @staticmethod
    def url(
        inst_id: str,
        data_type: Literal["klines", "trades", "fundingrates"],
        time_type: Literal["futures", "spot"],
        date: datetime,
        freq: str
    ):
        # https://historical-data.kucoin.com/data/futures/daily/klines/1000000MOGUSDTM/12h/1000000MOGUSDTM-12h-2025-11-26.zip
        # https://historical-data.kucoin.com/data/futures/daily/fundingRates/1000000MOGUSDTM/1000000MOGUSDTM-fundingRates-2025-08-14.zip
        # https://historical-data.kucoin.com/data/futures/daily/trades/1000000MOGUSDTM/1000000MOGUSDTM-trades-2025-11-26.zip
        # https://historical-data.kucoin.com/data/spot/daily/klines/0GUSDT/12h/0GUSDT-12h-2025-11-26.zip
        # https://historical-data.kucoin.com/data/spot/daily/trades/0GUSDT/0GUSDT-trades-2025-11-26.zip

        base_url = "https://historical-data.kucoin.com/data"

        file_date = date.strftime("%Y-%m-%d")

        if data_type == "klines":
            file = f"{inst_id}-{freq}-{file_date}.zip"
            url = f"{base_url}/{time_type}/daily/{data_type}/{inst_id}/{freq}/{file}"
        else:
            file = f"{inst_id}-{data_type}-{file_date}.zip"
            url = f"{base_url}/{time_type}/daily/{data_type}/{inst_id}/{file}"

        return {
            "url": url,
            "file": file,
            "data_type": data_type,
        }

    def dump(
        self,
        data_type: Literal["klines", "trades", "fundingRates"],
        freq: Literal["1m", "5m", "15m", "1h", "8h", "12h", "1d"] = "1d", #klines才用得上
        info: Optional[list[Instrument]] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        all_daily: bool = True,
        concurrency: int = 5,
    ):
        asyncio.run(
            self._dump(
                data_type,
                info,
                start_date,
                end_date,
                all_daily=all_daily,
                concurrency=concurrency,
                freq=freq,
            )
        )

    async def _dump(
        self,
        data_type: Literal["klines", "trades", "fundingRates"],
        info: Optional[list[Instrument]] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        all_daily: bool = True,
        concurrency: int = 5,
        freq: Literal["1m", "5m", "15m", "1h", "8h", "12h", "1d"] = "1d",
    ):
        if info is None:
            info = self._info
        if end_date is None:
            end_date = self._get_end()

        semaphore = asyncio.Semaphore(concurrency)

        async def _download_with_semaphore(inst_id, url, file, data_type):
            async with semaphore:
                return await self._download_file(inst_id, url, file, data_type, freq)

        for inst in tqdm(info, desc="Instruments", unit="inst"):
            inst_start = (
                start_date
                if start_date and start_date > self._get_start(inst, data_type)
                else self._get_start(inst, data_type)
            )
            daily_dates = self._generate_dates(
                inst_start,
                end_date,
                all_daily,
            )

            tasks = []

            for date in daily_dates:
                url_info = self.url(
                    inst.instId,
                    data_type,
                    self._inst_type,
                    date,
                    freq,
                )
                tasks.append(
                    _download_with_semaphore(
                        inst.instId,
                        url_info["url"],
                        url_info["file"],
                        url_info["data_type"],
                    )
                )
            await tqdm.gather(*tasks, leave=False)

    async def _check_url_exists(self, url: str) -> bool:
        """Check if URL exists using HEAD request"""
        try:
            async with httpx.AsyncClient() as client:
                response = await client.head(url, follow_redirects=True, timeout=10.0)
                return response.status_code == 200
        except Exception:
            return False

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(3),
        wait=tenacity.wait_exponential(exp_base=2, multiplier=2, max=16),
        retry=tenacity.retry_if_not_exception_type(httpx.HTTPStatusError),
    )
    async def _download_file(
        self, inst_id: str, url: str, file: str, data_type: str, freq: str
    ):
        if data_type == "klines" :
            zip_path = os.path.join(self._save_dir, data_type, inst_id, freq, file)
        else:
            zip_path = os.path.join(self._save_dir, data_type, inst_id, file)
        parquet_path = zip_path.replace(".zip", ".parquet")

        if os.path.exists(parquet_path) and not self._redownload:
            self._logger.debug(
                f"File already exists: {parquet_path}, skipping download."
            )
            return

        # If zip file exists, skip download and go directly to parsing
        if os.path.exists(zip_path) and not self._redownload:
            self._logger.debug(
                f"Zip file already exists: {zip_path}, skipping download and parsing directly."
            )
            self._parse_and_save(zip_path, parquet_path, data_type, inst_id)
            return

        # If redownload is True, delete existing files
        if self._redownload:
            if os.path.exists(parquet_path):
                os.remove(parquet_path)
                self._logger.debug(f"Deleted existing parquet file: {parquet_path}")
            if os.path.exists(zip_path):
                os.remove(zip_path)
                self._logger.debug(f"Deleted existing zip file: {zip_path}")

        # Check if URL exists first
        if not await self._check_url_exists(url):
            self._logger.debug(f"URL not found (404): {url}, skipping.")
            return

        os.makedirs(os.path.dirname(zip_path), exist_ok=True)
        async with httpx.AsyncClient(timeout=1000.0, follow_redirects=True) as client:
            response = await client.get(url)
            response.raise_for_status()

            if data_type == "trades":
                with open(zip_path, "wb") as f:
                    async for chunk in response.aiter_bytes(chunk_size=self._chunk_size):
                        f.write(chunk)
            else:
                with open(zip_path, "wb") as f:
                    f.write(response.content)

        self._parse_and_save(zip_path, parquet_path, data_type, inst_id)


    def _parse_and_save(self, zip_path: str, parquet_path: str, data_type: str, inst_id: str):
        """Parse CSV from zip file and save as parquet"""
        with ZipFile(zip_path, "r") as zf:
            csv_data = zf.read(zf.namelist()[0])

        if data_type == "klines":
            # Field name	Description
            # open_time	The unix timestamp (in milliseconds) of when the candlestick starts.
            # open	The open price of the candlestick.
            # high	The highest price reached during the candlestick period.
            # low	The lowest price reached during the candlestick period.
            # close	The close price of the candlestick.
            # vol	Trading volume in contracts. For derivatives, it is the number of contracts, and for spot/margin, it is the quantity in base currency.
            df = pl.read_csv(
                csv_data,
                skip_rows=1,
                has_header=False,
                new_columns=[
                    "open_time",
                    "open",
                    "high",
                    "low",
                    "close",
                    "vol",
                ],
                dtypes={
                    "open_time": pl.Int64,
                    "open": pl.Float64,
                    "high": pl.Float64,
                    "low": pl.Float64,
                    "close": pl.Float64,
                    "vol": pl.Float64,
                },
            )
            df.write_parquet(parquet_path)
        elif data_type == "trades":
            # instrument_name	The full name of the trading instrument.
            # trade_id	A unique identifier for the trade
            # side	The direction of the trade: buy or sell
            # size	The volume of the trade
            # price	The price at which the trade was executed
            # created_time	The unix timestamp (in milliseconds) of when the trade was created.

            # Read CSV with unknown columns first to check column count
            temp_df = pl.read_csv(
                csv_data,
                skip_rows=1,
                has_header=False,
            )

            df = pl.read_csv(
                    csv_data,
                    skip_rows=1,
                    has_header=False,
                    new_columns=[
                        "trade_id",
                        "created_time",
                        "price",
                        "size",
                        "side",
                    ],
                    dtypes={
                        "trade_id": pl.String,
                        "created_time": pl.Int64,
                        "price": pl.Float64,
                        "size": pl.Float64,
                        "side": pl.String,
                    },
                )

            # Add String dtype for instrument_name column if not already present in dtypes
            # df = df.with_columns(pl.col("instrument_name").cast(pl.String))
            df.write_parquet(parquet_path)
        elif data_type == "fundingRates":
            # instrument_name	The full name of the trading instrument.
            # funding_rate	The realized funding rate at the most recent settlement.
            # funding_time	The unix timestamp (in milliseconds) of when the funding rate was last settled.
            df = pl.read_csv(
                csv_data,
                skip_rows=1,
                has_header=False,
                new_columns=[
                    "instrument_name",
                    "funding_time",
                    "funding_rate",
                ],
                dtypes={
                    "instrument_name": pl.String,
                    "funding_time": pl.Int64,
                    "funding_rate": pl.Float64,
                },
            )
            df.write_parquet(parquet_path)
        os.remove(zip_path)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)

    dumper = KucoinDumper(
        inst_type="futures",
        base=["1000000MOG", "ASTER"],
        quote="USDT",
        save_dir="C:\\repos\\okx-data-dump\\share\\kucoin_data",
        redownload=True,
    )
    dumper.dump(
        data_type="fundingRates",
        end_date=datetime(2025, 8, 14),
        freq="1d",
    )
