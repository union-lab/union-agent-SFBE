"""验证反审核/删单巡检任务对金蝶查询异常的防误撤保护。

回归场景：2026-11-27 03:01 凌晨金蝶短暂异常时，FHTZ20261125000368 因查询报错返回空值被误判为删单撤回。
"""
from __future__ import annotations

from datetime import datetime, timezone

from app.api.routes.sf_dashboard import STATUS_LABELS
from app.services import sf_automation, sf_outbound


class _FakeAcquire:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakePool:
    def __init__(self, conn):
        self._conn = conn

    def acquire(self):
        return _FakeAcquire(self._conn)


class _FakeConn:
    def __init__(self, records):
        self.records = records
        self.executed = []

    async def fetchval(self, *_args):
        return True

    async def fetch(self, *_args):
        return self.records

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        return "UPDATE 1"


def _run_immediate(coro):
    """无需创建 Windows socketpair 事件循环即可同步驱动全 mock 协程。"""
    try:
        coro.send(None)
    except StopIteration as exc:
        return exc.value
    finally:
        coro.close()
    raise AssertionError("mocked coroutine unexpectedly suspended")


def test_query_kingdee_doc_status_checked_distinguishes_error_from_not_found() -> None:
    class _StubKd:
        def __init__(self, mode, payload=None):
            self.mode = mode
            self.payload = payload

        async def query(self, *_args, **_kwargs):
            if self.mode == "raise":
                raise RuntimeError("ReadTimeout at 03:01 AM")
            return self.payload

    # 1. 网络/HTTP 异常 -> QUERY_ERROR（绝不能当作 NOT_FOUND）
    state, status, _ = _run_immediate(
        sf_automation._query_kingdee_doc_status_checked(
            _StubKd("raise"), "SAL_DELIVERYNOTICE", "FHTZ20261125000368"
        )
    )
    assert state == sf_automation._KD_DOC_QUERY_ERROR
    assert status is None

    # 2. 金蝶返回二维错误字典 [[{'Result': {'ResponseStatus': {'IsSuccess': False}}}]] -> QUERY_ERROR
    state, status, _ = _run_immediate(
        sf_automation._query_kingdee_doc_status_checked(
            _StubKd(
                "ok",
                [[{"Result": {"ResponseStatus": {"ErrorCode": 500, "IsSuccess": False}}}]],
            ),
            "SAL_DELIVERYNOTICE",
            "FHTZ20261125000368",
        )
    )
    assert state == sf_automation._KD_DOC_QUERY_ERROR
    assert status is None

    # 3. 金蝶明确返回空列表 [] -> NOT_FOUND
    state, status, _ = _run_immediate(
        sf_automation._query_kingdee_doc_status_checked(
            _StubKd("ok", []), "SAL_DELIVERYNOTICE", "FHTZ20261125000368"
        )
    )
    assert state == sf_automation._KD_DOC_NOT_FOUND
    assert status is None

    # 4. 金蝶正常返回单据行 -> FOUND
    state, status, approve = _run_immediate(
        sf_automation._query_kingdee_doc_status_checked(
            _StubKd("ok", [["FHTZ20261125000368", "C", "2026-11-26T07:51:00.847"]]),
            "SAL_DELIVERYNOTICE",
            "FHTZ20261125000368",
        )
    )
    assert state == sf_automation._KD_DOC_FOUND
    assert status == "C"
    assert approve == "2026-11-26T07:51:00.847"


def test_scan_unaudit_never_cancels_when_kingdee_query_errors(monkeypatch) -> None:
    conn = _FakeConn(
        [
            {
                "id": 102337,
                "bill_no": "FHTZ20261125000368",
                "bill_type": "outbound",
                "erp_order": "FHTZ20261125000368",
                "status": "success",
                "sf_receipt_id": "SO117679780397067",
                "created_at": datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc),
            }
        ]
    )

    class _ErrKd:
        def __init__(self, **_kwargs):
            pass

        async def login(self):
            return {"success": True}

        async def query(self, *_args, **_kwargs):
            raise RuntimeError("Kingdee DB maintenance timeout")

    async def fake_get_pool():
        return _FakePool(conn)

    async def noop_sleep(*_args):
        return None

    async def unexpected_cancel(*_args, **_kwargs):
        raise AssertionError("金蝶查询异常时严禁调用顺丰撤单接口")

    monkeypatch.setattr(sf_automation, "get_pool", fake_get_pool)
    monkeypatch.setattr(sf_automation, "KingdeeClient", _ErrKd)
    monkeypatch.setattr(sf_automation.asyncio, "sleep", noop_sleep)
    monkeypatch.setattr(sf_outbound, "cancel_outbound_order", unexpected_cancel)

    count = _run_immediate(sf_automation.scan_unaudit_and_cancel())
    assert count == 0
    assert [sql for sql, _ in conn.executed if "UPDATE" in sql] == []


def test_scan_unaudit_aborts_when_canary_probe_fails(monkeypatch) -> None:
    conn = _FakeConn(
        [
            {
                "id": 102340,
                "bill_no": "FHTZ20261125000360",
                "bill_type": "outbound",
                "erp_order": "FHTZ20261125000360",
                "status": "success",
                "sf_receipt_id": "SO117679780300000",
                "created_at": datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc),
            }
        ]
    )
    responses = iter([[], [], []])  # 第3次存活探针也返回空 [] -> 判定账套/权限异常，不撤单

    class _SeqKd:
        def __init__(self, **_kwargs):
            pass

        async def login(self):
            return {"success": True}

        async def query(self, *_args, **_kwargs):
            return next(responses)

    async def fake_get_pool():
        return _FakePool(conn)

    async def noop_sleep(*_args):
        return None

    async def unexpected_cancel(*_args, **_kwargs):
        raise AssertionError("存活探针未通过时严禁调用顺丰撤单接口")

    monkeypatch.setattr(sf_automation, "get_pool", fake_get_pool)
    monkeypatch.setattr(sf_automation, "KingdeeClient", _SeqKd)
    monkeypatch.setattr(sf_automation.asyncio, "sleep", noop_sleep)
    monkeypatch.setattr(sf_outbound, "cancel_outbound_order", unexpected_cancel)

    count = _run_immediate(sf_automation.scan_unaudit_and_cancel())
    assert count == 0
    assert [sql for sql, _ in conn.executed if "UPDATE" in sql] == []


def test_scan_unaudit_cancels_only_when_twice_empty_and_canary_alive(monkeypatch) -> None:
    conn = _FakeConn(
        [
            {
                "id": 102971,
                "bill_no": "FHTZ20261126000269",
                "bill_type": "outbound",
                "erp_order": "FHTZ20261126000269",
                "status": "success",
                "sf_receipt_id": "SO1176999",
                "created_at": datetime(2026, 11, 26, 5, 30, tzinfo=timezone.utc),
            }
        ]
    )
    responses = iter([[], [], [["FHTZ20261126000001"]]])
    cancelled_calls = []

    class _SeqKd:
        def __init__(self, **_kwargs):
            pass

        async def login(self):
            return {"success": True}

        async def query(self, *_args, **_kwargs):
            return next(responses)

    async def fake_get_pool():
        return _FakePool(conn)

    async def noop_sleep(*_args):
        return None

    async def noop_alert(*_args, **_kwargs):
        return None

    async def fake_cancel(**kwargs):
        cancelled_calls.append(kwargs)
        return {"head": "OK"}

    monkeypatch.setattr(sf_automation, "get_pool", fake_get_pool)
    monkeypatch.setattr(sf_automation, "KingdeeClient", _SeqKd)
    monkeypatch.setattr(sf_automation.asyncio, "sleep", noop_sleep)
    monkeypatch.setattr(sf_automation, "_send_wecom_alert", noop_alert)
    monkeypatch.setattr(sf_outbound, "cancel_outbound_order", fake_cancel)

    count = _run_immediate(sf_automation.scan_unaudit_and_cancel())
    assert count == 1
    assert len(cancelled_calls) == 1
    assert cancelled_calls[0]["erp_order"] == "FHTZ20261126000269"
    updates = [sql for sql, _ in conn.executed if "UPDATE" in sql]
    assert len(updates) == 1
    assert "cancelled_by_deletion" in updates[0]


def test_cancelled_by_deletion_status_label_registered() -> None:
    assert STATUS_LABELS["cancelled_by_deletion"] == "删单·已自动撤回"
