# KuCoin 历史数据下载工具

一个用于批量抓取交易所历史数据的 Python 项目。目前包含：

- `kucoin_dump.py`：KuCoin 现货 / 交割合约 历史数据下载器（本 README 重点介绍）。

## KuCoin Downloader 功能概览

- **支持数据类型**：`klines`、`trades`、`fundingrates`。
- **支持市场类型**：现货 (`spot`)、交割合约 (`futures`)。
- **按日归档**：自动拼接 KuCoin 官方历史数据 URL，下载压缩包并转换为 Parquet。
- **并发下载**：基于 `asyncio` 与 `httpx`，可配置并发度、重试与断点续传。
- **字段过滤**：可按 `base` / `quote` 筛选交易对，或一次性全量拉取。
- **数据校验**：请求前先 HEAD 检查是否存在，避免下载 404 文件。

## 环境依赖

- Python 3.10+（示例使用 3.12）
- 主要第三方库：`httpx`、`tenacity`、`tqdm`、`polars`、`requests`

安装依赖：

```bash
pip install -r requirements.txt
# 或者按需手动安装
pip install httpx tenacity tqdm polars requests
```

## KuCoin Downloader 使用示例

```python
from datetime import datetime
from kucoin_dump import KucoinDumper

dumper = KucoinDumper(
  inst_type="futures",         # "spot" 或 "futures"
  base=["BTC", "ETH"],         # 可传 str / list[str] / None
  quote="USDT",                # 同上；为空则不过滤
  save_dir="./share/kucoin_data",
  redownload=False,             # True 时会删除旧 parquet/zip 并重新下载
  chunk_size=1024 * 32,         # trades 为流式写入，可调 chunk 大小
)

dumper.dump(
  data_type="trades",          # "klines" / "trades" / "fundingrates"
  freq="1m",                   # 仅 klines 使用，匹配 KuCoin 数据目录
  start_date=datetime(2024, 1, 1),
  end_date=datetime(2024, 3, 31),
  concurrency=5,                # 并发量
  all_daily=True,               # True 时逐日迭代；False 可配合自定义日期列表
)
```

运行命令：

```bash
python kucoin_dump.py
```

脚本末尾提供了一个示例入口，可按需要修改参数并直接运行。

## 输出目录结构

```
share/
└── kucoin_data/
  ├── futures/
  │   └── trades/
  │       └── BTCUSDTM/
  │           ├── BTCUSDTM-trades-2024-01-01.parquet
  │           └── ...
  └── spot/
    └── klines/
      └── ...
```

每个交易对对应一个文件夹，按数据类型划分，并以日期命名 Parquet 文件。

## 数据字段

- `klines`：`open_time`、`open`、`high`、`low`、`close`、`vol`
- `trades`：`trade_id`、`created_time`、`price`、`size`、`side`
- `fundingrates`：`instrument_name`、`funding_rate`、`funding_time`

如需高精度（例如 1e-6 量级的资金费率），可在 `polars` 中将对应字段转为 `pl.Decimal128`，或在后续处理时改用 `decimal.Decimal`。

## 参数说明

| 参数 | 说明 |
| --- | --- |
| `inst_type` | 市场类型，`spot` 或 `futures` |
| `base` / `quote` | 交易对筛选，传 `None` 表示不过滤 |
| `save_dir` | 数据根目录，实际保存路径会追加 `/{inst_type}/{data_type}/{instId}` |
| `chunk_size` | `trades` 下载的流式写入块大小 |
| `redownload` | 是否强制重下（删除已存在的 zip 与 parquet） |
| `freq` | K 线周期，需与 KuCoin 官网目录一致（如 `1m`、`12h`、`1d`） |
| `concurrency` | 并发协程数量 |

## OKX Downloader 简述

项目中同时保留了早期的 OKX 数据下载实现，使用方式与 KuCoin 类似，详情请参考 `okx_dump/dump_v2.py` 中的 `DataDumper` 类及其注释。

## 常见问题

1. **下载失败且提示 BadZipFile**：请确认 URL 是否存在（脚本会先 HEAD 检查），以及本地网络能否正确访问 CloudFront 与 KuCoin 官网。
2. **返回 0 文件**：检查 `_first_dates` 中设定的起始日期是否早于你的 `start_date`，否则会生成空的日期列表。
3. **需要代理**：当前脚本未内置代理配置，可自行在 `httpx.AsyncClient` 中增加 `proxies` 参数。

欢迎提 Issue 或 PR，一起完善更多交易所的数据抓取能力。
