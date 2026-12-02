"""qsched —— 复用排序分片的小查询调度器。"""

from .model import Cursor, KeySpec, Page, Query, RowRef, TieMode
from .scheduler import Scheduler
from .source import CountingSource

__all__ = [
    "Cursor",
    "KeySpec",
    "Page",
    "Query",
    "RowRef",
    "Scheduler",
    "TieMode",
    "CountingSource",
]

__version__ = "1.0.0"
