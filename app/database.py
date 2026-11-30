"""SQLAlchemy 引擎与会话管理。"""
from collections.abc import Iterator

from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker
from sqlalchemy.pool import NullPool

from app.config import DATABASE_URL

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_size=20,
    max_overflow=20,
    future=True,
)


@event.listens_for(engine, "checkout")
def _guard_against_autocommit_leak(dbapi_connection, connection_record, proxy):
    """兜底：普通连接池里的连接永远不允许处于自动提交模式。

    正常路径不会改动池内连接的会话状态；这里只防御性纠正，
    保证普通请求始终运行在显式事务中（回滚能真正撤销写入）。
    """
    if getattr(dbapi_connection, "autocommit", False):
        dbapi_connection.autocommit = False


# 数据库级唯一索引用专用引擎：
#   * NullPool：每次 checkout 都新建物理连接，用完立即断开，绝不回到普通连接池，
#     因此 autocommit / lock_timeout / statement_timeout 等会话级状态不会泄漏给
#     普通请求；
#   * AUTOCOMMIT：CREATE INDEX CONCURRENTLY 不能运行在事务块内。
# 无论建索引成功、失败还是超时，普通请求使用的连接池都未被触碰。
def make_ddl_engine(url=None):
    """按目标库创建一个一次性连接的 AUTOCOMMIT 引擎（NullPool，不缓存连接）。"""
    return create_engine(
        url if url is not None else DATABASE_URL,
        poolclass=NullPool,
        isolation_level="AUTOCOMMIT",
        pool_pre_ping=True,
        future=True,
    )


ddl_engine = make_ddl_engine()


def ddl_engine_for(bind=None):
    """返回与给定会话绑定的库匹配的 DDL 引擎，以及调用方是否需负责释放它。

    通常直接复用模块级 ``ddl_engine``；仅当会话被绑定到不同 URL（例如测试
    使用独立数据库）时，才创建临时引擎，由调用方用完后 dispose。
    """
    url = getattr(bind, "url", None)
    if url is None:
        url = getattr(getattr(bind, "engine", None), "url", None)
    if url is None or url == ddl_engine.url:
        return ddl_engine, False
    return make_ddl_engine(url), True


SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    expire_on_commit=False,
    future=True,
)


class Base(DeclarativeBase):
    pass


def get_db() -> Iterator[Session]:
    """FastAPI 依赖：每个请求一个会话，请求结束自动关闭。"""
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()
