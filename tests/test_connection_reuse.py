"""连接复用回归测试：建索引不得污染普通请求借到的连接。

背景：若建唯一索引时把连接池里的连接改成自动提交并设置专用超时，连接回池后
普通请求借到它，事务回滚将失效（写入被自动提交），并继承错误的超时设置。
本文件验证成功、失败、超时三条路径都不会污染普通连接池。
"""
import threading

from sqlalchemy import func, select, text
from sqlalchemy.pool import NullPool

from app import services
from app.config import UNIQUE_INDEX_NAME
from app.database import SessionLocal, ddl_engine, engine
from app.models import STATUS_ACTIVE, Device

# SHOW 出的会话参数基线：建索引前后必须一致
SETTINGS = ("lock_timeout", "statement_timeout")


def _idle_snapshots() -> list[tuple[bool, str, str]]:
    """直接检查普通连接池中每条空闲物理连接的事务模式与会话超时。"""
    snapshots = []
    for record in list(getattr(engine.pool, "_pool", [])):
        dbapi = record.dbapi_connection
        if dbapi is None:
            continue
        autocommit = bool(dbapi.autocommit)
        values = []
        with dbapi.cursor() as cur:
            for name in SETTINGS:
                cur.execute(f"SHOW {name}")
                values.append(cur.fetchone()[0])
        dbapi.rollback()
        snapshots.append((autocommit, *values))
    return snapshots


def _ensure_pooled_connection() -> tuple[str, str]:
    """先占用再归还一条连接，确保池中至少有一条空闲连接可供检查。

    返回普通连接的会话超时基线（未受建索引影响时应始终等于它）。
    """
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    snapshots = _idle_snapshots()
    assert snapshots, "普通连接池中应至少有一条空闲连接"
    return snapshots[0][1:]


def _assert_pool_unpolluted(baseline_settings: tuple[str, str]) -> None:
    snapshots = _idle_snapshots()
    assert snapshots, "普通连接池中应至少有一条空闲连接"
    for autocommit, lock_timeout, statement_timeout in snapshots:
        assert autocommit is False, "普通连接不得处于自动提交模式"
        assert (lock_timeout, statement_timeout) == baseline_settings


def _device_count(serial_norm: str) -> int:
    with SessionLocal() as session:
        return session.scalar(
            select(func.count(Device.id)).where(
                Device.serial_norm == serial_norm
            )
        )


def _create_device(serial: str) -> str:
    with SessionLocal() as session:
        device = Device(
            serial=serial,
            serial_norm=serial.upper(),
            status=STATUS_ACTIVE,
        )
        session.add(device)
        session.commit()
        return str(device.id)


def _rollback_leaves_nothing(serial: str):
    """模拟普通请求：写入后回滚，本次写入不应落库。"""
    with SessionLocal() as session:
        session.add(
            Device(
                serial=serial,
                serial_norm=serial.upper(),
                status=STATUS_ACTIVE,
            )
        )
        session.flush()
        session.rollback()
    assert _device_count(serial.upper()) == 0


def _index_is_valid() -> bool:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT i.indisvalid
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indexrelid
                WHERE c.relname = :name
                """
            ),
            {"name": UNIQUE_INDEX_NAME},
        ).first()
    return bool(row and row[0])


def test_ddl_uses_dedicated_non_pooled_engine():
    """建索引使用独立的 NullPool 引擎，物理连接用后即弃。"""
    assert isinstance(ddl_engine.pool, NullPool)
    assert ddl_engine is not engine


def test_guard_neutralizes_autocommit_on_checkout():
    """直接模拟泄漏：池内连接被改成自动提交后，下一次借出必须已被纠正。

    这是错误修复前建索引的真实副作用；兜底监听器保证即便发生，普通请求
    也不会在自动提交模式下运行。
    """
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    records = [
        r
        for r in getattr(engine.pool, "_pool", [])
        if r.dbapi_connection is not None
    ]
    assert records, "普通连接池中应至少有一条空闲连接"

    for record in records:  # 模拟被污染的池内连接
        record.dbapi_connection.autocommit = True
    try:
        with engine.connect() as conn:
            dbapi = conn.connection.dbapi_connection
            assert dbapi.autocommit is False, "借出连接应已被纠正为非自动提交"
            conn.execute(text("SELECT 1"))
    finally:
        for record in records:
            dbapi = record.dbapi_connection
            if dbapi is not None and not dbapi.closed and dbapi.autocommit:
                dbapi.autocommit = False

    assert all(
        not r.dbapi_connection.autocommit
        for r in records
        if r.dbapi_connection is not None
    )


def test_enable_success_does_not_pollute_normal_pool(client):
    _create_device("Keep01")
    baseline = _ensure_pooled_connection()

    r = client.post("/api/v1/unique-constraint/enable")
    assert r.status_code == 200, r.text
    assert _index_is_valid() is True

    _assert_pool_unpolluted(baseline)
    _rollback_leaves_nothing("Ghost01")


def test_enable_failure_does_not_pollute_normal_pool(client):
    # 存在重号 -> 启用被拒绝（失败路径）
    _create_device("Dup01")
    _create_device("dup01")
    baseline = _ensure_pooled_connection()

    r = client.post("/api/v1/unique-constraint/enable")
    assert r.status_code == 409
    assert r.json()["code"] == "duplicates_remaining"

    _assert_pool_unpolluted(baseline)
    _rollback_leaves_nothing("Ghost02")


def test_enable_timeout_does_not_pollute_normal_pool_and_is_retriable(
    client, monkeypatch
):
    """建索引锁超时：普通连接池不受影响；解除阻塞后原接口可重试成功。"""
    _create_device("Solo02")
    baseline = _ensure_pooled_connection()
    # 缩短建索引连接的锁等待，避免用例真的等 5 秒
    monkeypatch.setattr(services, "UNIQUE_INDEX_LOCK_TIMEOUT", "100ms")

    holder = engine.connect()
    try:
        # 与 CREATE INDEX CONCURRENTLY 所需的 SHARE UPDATE EXCLUSIVE 冲突
        holder.execute(
            text("LOCK TABLE devices IN SHARE UPDATE EXCLUSIVE MODE")
        )
        r = client.post("/api/v1/unique-constraint/enable")
    finally:
        holder.rollback()
        holder.close()

    assert r.status_code == 409
    assert r.json()["code"] == "unique_index_build_failed"
    assert _index_is_valid() is False

    # 超时路径同样不得污染普通连接池
    _assert_pool_unpolluted(baseline)
    _rollback_leaves_nothing("Ghost03")

    # 原接口重试：失败遗留的 invalid 索引被清理后重建成功
    retry = client.post("/api/v1/unique-constraint/enable")
    assert retry.status_code == 200, retry.text
    assert _index_is_valid() is True


def test_concurrent_same_serial_case_variants_only_one_succeeds(client):
    """库级唯一约束生效前，忽略大小写的同号并发登记仍只能成功一笔。"""
    assert _index_is_valid() is False
    serials = ["RaceC01", "racec01", "RACEC01", "rAcEc01"] * 3
    barrier = threading.Barrier(len(serials))
    codes: list[int] = []
    lock = threading.Lock()

    def worker(serial: str):
        barrier.wait()
        code = client.post("/api/v1/devices", json={"serial": serial}).status_code
        with lock:
            codes.append(code)

    threads = [threading.Thread(target=worker, args=(s,)) for s in serials]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(codes).count(201) == 1
    assert sorted(codes).count(409) == len(serials) - 1
    assert _device_count("RACEC01") == 1
