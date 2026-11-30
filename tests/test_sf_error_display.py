from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest

from app.api.routes import sf_dashboard
from app.services import sf_outbound
from app.services.sf_error_display import (
    classify_error_source,
    fill_push_error,
    response_error,
)


def xml(note="系统不能识别[中袋]的商品单位", result="2", bill="P1"):
    return (
        '<Response><Head>PART</Head><Body><SaleOrderResponse><SaleOrders>'
        f'<SaleOrder><Result>{result}</Result><Note>{note}</Note>'
        f'<ErpOrder>{bill}</ErpOrder></SaleOrder>'
        '</SaleOrders></SaleOrderResponse></Body></Response>'
    )


def run(coro):
    try:
        coro.send(None)
    except StopIteration as exc:
        return exc.value
    raise AssertionError("mock coroutine suspended")


def mock_pool(monkeypatch, conn):
    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield conn
    monkeypatch.setattr(sf_dashboard, "get_pool", AsyncMock(return_value=Pool()))


def test_order_error_and_namespace():
    assert response_error(xml(), ["P1"]) == "系统不能识别[中袋]的商品单位"
    assert response_error(xml().replace('<Response>', '<Response xmlns="urn:sf">'), ["P1"])
    assert response_error(xml("订单不存在"), ["P1"]) == "订单不存在"


def test_does_not_show_other_orders_or_success_notes():
    assert response_error(xml(), ["P2"]) is None
    assert response_error(xml("处理成功", result="1"), ["P1"]) is None
    assert response_error(xml().replace('SaleOrder', 'PurchaseOrder'), ["P1"])


@pytest.mark.parametrize("raw", [None, "", "<invalid", "<html>502 Bad Gateway</html>"])
def test_missing_malformed_response_has_safe_fallback(raw):
    assert response_error(raw) is None


def test_top_level_error():
    raw = '<Response><Head>ERR</Head><Error code="E01">请求格式错误</Error></Response>'
    assert response_error(raw) == "请求格式错误（错误码：E01）"


def test_existing_business_error_and_non_failed_preserved():
    rec = dict(status="failed", bill_no="P1", sf_response=xml(), error_message="金蝶审核失败")
    fill_push_error(rec)
    assert rec["error_message"] == "金蝶审核失败"
    assert rec["error_source"] == "internal_kingdee"
    assert rec["error_source_label"] == "内部·金蝶"
    rec.update(status="success", error_message=None)
    fill_push_error(rec)
    assert rec["error_message"] is None
    assert rec["error_source"] is None
    assert rec["error_source_label"] is None


@pytest.mark.parametrize(
    "record,expected_source,expected_label",
    [
        # 顺丰侧：JS脚本/字段映射/HTML网关/商品同步/回调/撤回
        (
            dict(
                status="failed",
                bill_no="P1",
                error_message=None,
                sf_response=xml("通过JS脚本[W5954866399-05_R_ORDER_WS_TO_SIM_JS_145237929]转换值失败!失败原因：系统不能识别[中袋]的商品单位"),
            ),
            "sf",
            "顺丰侧",
        ),
        (
            dict(status="failed", bill_no="P1", error_message=None, sf_response="<html>502 Bad Gateway</html>"),
            "sf",
            "顺丰侧",
        ),
        (
            dict(status="failed", bill_no="P1", error_message="商品档案推送失败 1 个，中止出库单推送: ['RH0AN0036']", sf_response=None),
            "sf",
            "顺丰侧",
        ),
        (
            dict(status="unaudit_cancel_failed", bill_no="P1", error_message="订单已打包无法取消", sf_response=None),
            "sf",
            "顺丰侧",
        ),
        (
            dict(status="callback_mismatch", bill_no="P1", error_message=None, sf_response=None),
            "sf",
            "顺丰侧",
        ),
        (
            dict(status="timeout_alert", bill_no="P1", error_message=None, sf_response=None),
            "sf",
            "顺丰侧",
        ),
        (
            dict(status="outstock_created_no_callback", bill_no="P1", error_message=None, sf_response=None),
            "sf",
            "顺丰侧",
        ),
        (
            dict(
                status="outstock_created_no_callback",
                bill_no="P1",
                error_message="[回填标记 11-25 10:00] 顺丰回调缺失，XSCK 已通过 WMS 兜底自动建出，请抽查对账",
                sf_response=None,
            ),
            "sf",
            "顺丰侧",
        ),
        # 内部·金蝶
        (
            dict(
                status="outstock_failed",
                bill_no="P1",
                error_message="[sf-audit-retry:1] 单据编号为“XSCK1”的销售出库单，GSP类型单据,实发数量不能大于合格数量",
                sf_response=None,
            ),
            "internal_kingdee",
            "内部·金蝶",
        ),
        (
            dict(
                status="duplicate_outstock",
                bill_no="P1",
                error_message="FHTZ P1 在金蝶里对应 2 张 XSCK",
                sf_response=None,
            ),
            "internal_kingdee",
            "内部·金蝶",
        ),
        (
            dict(
                status="failed",
                bill_no="P1",
                error_message="金蝶单据缺少必填字段: 收货人姓名+收货地址，请在金蝶中补充后自动重推",
                sf_response=None,
            ),
            "internal_kingdee",
            "内部·金蝶",
        ),
        (
            dict(
                status="failed",
                bill_no="P1",
                error_message="幽灵单检测：金蝶查不到该单据(已删除或未审核)，拒绝推送",
                sf_response=None,
            ),
            "internal_kingdee",
            "内部·金蝶",
        ),
        (
            dict(
                status="auto_resolved",
                bill_no="P1",
                error_message="当前组织正在进行即时库存校对，请稍后操作！",
                sf_response=None,
            ),
            "internal_kingdee",
            "内部·金蝶",
        ),
        # 内部·系统
        (
            dict(
                status="failed",
                bill_no="P1",
                error_message="推送前闸拦截：金蝶 5 行 vs items_data 4 行，数据不一致，取消推送",
                sf_response=None,
            ),
            "internal_system",
            "内部·系统",
        ),
        (
            dict(
                status="failed",
                bill_no="P1",
                error_message="金蝶行数校验失败：应有 5 行，实际只拿到 4 行。",
                sf_response=None,
            ),
            "internal_system",
            "内部·系统",
        ),
        (
            dict(status="push_unknown", bill_no="P1", error_message="ReadTimeout", sf_response=None),
            "internal_system",
            "内部·系统",
        ),
        # 取消/正常无报错不打异常来源标签
        (dict(status="cancelled", bill_no="P1", error_message="中控平台手动取消", sf_response=None), None, None),
        (dict(status="cancelled_by_unaudit", bill_no="P1", error_message="金蝶反审核自动撤回", sf_response=None), None, None),
        (dict(status="outstock_created", bill_no="P1", error_message=None, sf_response=None), None, None),
        # 未识别文案降级为待确认
        (dict(status="failed", bill_no="P1", error_message="未知异常XYZ", sf_response=None), "unknown", "待确认"),
    ],
)
def test_error_source_classification(record, expected_source, expected_label):
    rec = dict(record)
    fill_push_error(rec)
    assert rec["error_source"] == expected_source
    assert rec["error_source_label"] == expected_label
    if expected_source:
        assert rec["error_source_hint"]
    else:
        assert rec["error_source_hint"] is None


def test_list_and_detail_source_consistent_for_resolved_with_sf_response():
    base = dict(
        status="auto_resolved",
        bill_no="P1",
        error_message="[金蝶复检 11-24 17:24] 金蝶已审核 XSCK1，自动确认正常",
    )
    list_row = dict(base, sf_response=None)
    detail_row = dict(base, sf_response=xml("订单号已存在"))
    assert classify_error_source(list_row) == classify_error_source(detail_row) == "internal_kingdee"


def test_history_list_and_detail_fill_without_database_writes(monkeypatch):
    record = dict(id=1, bill_no="P1", erp_order="P1", bill_type="outbound",
                  status="failed", error_message=None, sf_response=xml(), outstock_no=None)
    conn = AsyncMock()
    conn.fetch.return_value = [record]
    conn.fetchval.return_value = 1
    mock_pool(monkeypatch, conn)
    result = run(sf_dashboard.list_records(page=1, page_size=20))
    assert result["items"][0]["error_message"] == "系统不能识别[中袋]的商品单位"
    assert result["items"][0]["error_source"] == "sf"
    assert result["items"][0]["error_source_label"] == "顺丰侧"
    assert result["items"][0]["error_source_hint"]
    assert "sf_response" not in result["items"][0]
    conn.fetchrow.return_value = record
    conn.fetch.return_value = []
    detail = run(sf_dashboard.get_record_detail(1))
    assert detail["error_message"] == result["items"][0]["error_message"]
    assert detail["error_source"] == "sf"
    assert detail["error_source_label"] == "顺丰侧"
    assert detail["sf_response"] == xml()
    conn.execute.assert_not_called()


@pytest.mark.parametrize("raw,expected", [
    (xml("订单不存在"), "订单不存在"),
    ("<html>502</html>", "顺丰返回异常，未提供具体错误原因"),
])
def test_wms_query_returns_specific_reason(monkeypatch, raw, expected):
    conn = AsyncMock()
    conn.fetchrow.return_value = dict(id=1, bill_no="P1", bill_type="outbound")
    mock_pool(monkeypatch, conn)
    monkeypatch.setattr(sf_outbound, "query_outbound_status", AsyncMock(return_value={
        "head": "PART", "raw": raw,
    }))
    result = run(sf_dashboard.get_wms_status(1))
    assert result["success"] is False
    assert result["message"] == expected
    assert result["error_source"] == "sf"
    assert result["error_source_label"] == "顺丰侧"
    conn.execute.assert_not_called()


def test_cancel_unpushed_failed_outbound_when_sf_confirms_not_found(monkeypatch):
    conn = AsyncMock()
    conn.fetchrow.return_value = dict(
        id=101254,
        bill_no="FHTZ20261124000229",
        erp_order="FHTZ20261124000229",
        status="failed",
        bill_type="outbound",
        sf_receipt_id="",
    )
    mock_pool(monkeypatch, conn)
    monkeypatch.setattr(
        sf_outbound,
        "query_outbound_status",
        AsyncMock(return_value={"head": "PART", "raw": xml("订单不存在", bill="FHTZ20261124000229")}),
    )
    unexpected_cancel = AsyncMock()
    monkeypatch.setattr(sf_outbound, "cancel_outbound_order", unexpected_cancel)

    result = run(sf_dashboard.cancel_record(101254))
    assert result["success"] is True
    assert result["sf_result"]["not_in_sf"] is True
    unexpected_cancel.assert_not_called()
    conn.execute.assert_called_once()
    assert "顺丰无此单" in conn.execute.call_args.args[1]


@pytest.mark.parametrize(
    "status,receipt_id,wms_raw",
    [
        ("failed", "SO12345", xml("订单不存在", bill="P1")),
        ("success", "", xml("订单不存在", bill="P1")),
        ("failed", "", "<html>502 Bad Gateway</html>"),
    ],
)
def test_cancel_does_not_bypass_sf_without_all_preconditions(monkeypatch, status, receipt_id, wms_raw):
    from fastapi import HTTPException

    conn = AsyncMock()
    conn.fetchrow.return_value = dict(
        id=2,
        bill_no="P1",
        erp_order="P1",
        status=status,
        bill_type="outbound",
        sf_receipt_id=receipt_id,
    )
    mock_pool(monkeypatch, conn)
    monkeypatch.setattr(
        sf_outbound,
        "query_outbound_status",
        AsyncMock(return_value={"head": "PART", "raw": wms_raw}),
    )
    cancel_mock = AsyncMock(return_value={"success": False, "raw": xml("订单不存在", bill="P1")})
    monkeypatch.setattr(sf_outbound, "cancel_outbound_order", cancel_mock)

    with pytest.raises(HTTPException) as exc_info:
        run(sf_dashboard.cancel_record(2))
    assert exc_info.value.status_code == 502
    assert "订单不存在" in exc_info.value.detail
    cancel_mock.assert_called_once()
    conn.execute.assert_not_called()

