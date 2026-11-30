"""运行参数，全部通过环境变量覆盖。"""
import os

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://app:app@localhost:5432/snm",
)

# 序列号只允许英文字母和数字，长度上限
SERIAL_MAX_LENGTH = 128

# 归并重号清理完成后启用的数据库级唯一索引名
UNIQUE_INDEX_NAME = "ux_devices_serial_norm_active"

# 建唯一索引的一次性连接上的会话级超时（沿用原有取值）。
# 只作用于建索引的专用连接，不影响普通请求的事务模式与超时。
UNIQUE_INDEX_LOCK_TIMEOUT = os.getenv("UNIQUE_INDEX_LOCK_TIMEOUT", "5s")
UNIQUE_INDEX_STATEMENT_TIMEOUT = os.getenv(
    "UNIQUE_INDEX_STATEMENT_TIMEOUT", "60s"
)
