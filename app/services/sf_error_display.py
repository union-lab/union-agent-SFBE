"""从顺丰响应提取可读错误并归类异常来源，仅用于展示，不改变推送或重试行为。"""

import xml.etree.ElementTree as ET

ERROR_SOURCE_META: dict[str, dict[str, str]] = {
    "sf": {
        "label": "顺丰侧",
        "hint": "顺丰接口/仓内侧返回或回调异常，建议联系顺丰对接人排查",
    },
    "internal_kingdee": {
        "label": "内部·金蝶",
        "hint": "金蝶单据/GSP复核/出库审核问题，建议内部在金蝶核查处理",
    },
    "internal_system": {
        "label": "内部·系统",
        "hint": "我方同步服务内部校验或运行异常，建议联系内部研发排查",
    },
    "unknown": {
        "label": "待确认",
        "hint": "暂无法自动判定归属，请结合异常详情与顺丰原始响应确认",
    },
}

_CANCELLED_STATUSES = {
    "cancelled",
    "cancelled_by_unaudit",
    "cancelled_by_deletion",
    "cancel_success",
}
_KINGDEE_ERROR_STATUSES = {"outstock_failed", "duplicate_outstock"}
_SF_ERROR_STATUSES = {
    "unaudit_cancel_failed",
    "callback_mismatch",
    "timeout_alert",
    "outstock_created_no_callback",
}
_SYSTEM_ERROR_STATUSES = {"push_unknown"}
_SF_RESPONSE_STATUSES = {"failed", "unaudit_cancel_failed"}

_SYSTEM_TEXT_MARKERS = (
    "推送前闸拦截",
    "行数校验失败",
    "traceback",
    "connecterror",
    "readtimeout",
    "timed out",
    "连接超时",
)
_SF_TEXT_MARKERS = (
    "通过js脚本",
    "com.sf.",
    "fieldmappingexception",
    "顺丰错误码",
    "顺丰返回",
    "顺丰回调",
    "顺丰拒绝",
    "系统不能识别",
    "订单号已存在",
    "商品档案推送失败",
    "<response",
)
_KINGDEE_TEXT_MARKERS = (
    "金蝶",
    "xsck",
    "销售出库单",
    "gsp",
    "反写",
    "网控",
    "即时库存",
    "更新库存",
    "审核",
    "允许提交",
    "sf-audit-retry",
    "单据编号",
    "发货通知单",
    "幽灵单检测",
    "手动确认",
    "下推",
    "补审",
)


def response_error(raw, order_keys=()):
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        return None
    # 兼容带命名空间的顺丰报文。
    for node in root.iter():
        node.tag = node.tag.rsplit("}", 1)[-1]
    head = (root.findtext("Head") or "").strip()
    keys = {str(k) for k in order_keys if k}
    messages = []
    for order in root.iter():
        if order.tag not in {"SaleOrder", "PurchaseOrder"}:
            continue
        if keys and (order.findtext("ErpOrder") or "").strip() not in keys:
            continue
        result = (order.findtext("Result") or "").strip()
        if result == "1" or (not result and head == "OK"):
            continue
        note = (order.findtext("Note") or "").strip()
        if note and note not in messages:
            messages.append(note)
    for error in root.findall("./Error"):
        note = (error.text or "").strip()
        code = (error.get("code") or "").strip()
        message = f"{note}（错误码：{code}）" if note and code else note
        if not message and code:
            message = f"顺丰错误码：{code}"
        if message and message not in messages:
            messages.append(message)
    return "；".join(messages)[:2000] or None


def _classify_error_text(text: str) -> str | None:
    lowered = text.strip().lower()
    if not lowered:
        return None
    if any(marker in lowered for marker in _SYSTEM_TEXT_MARKERS):
        return "internal_system"
    if any(marker in lowered for marker in _SF_TEXT_MARKERS):
        return "sf"
    if any(marker in lowered for marker in _KINGDEE_TEXT_MARKERS):
        return "internal_kingdee"
    return None


def classify_error_source(record, *, filled_from_sf: bool = False) -> str | None:
    """根据记录状态与展示文案判定异常来源（顺丰侧 / 内部·金蝶 / 内部·系统 / 待确认）。

    仅在 status 属于推送/撤回失败时参考 sf_response，保证列表页与详情页判定结果严格一致。
    """
    status = (record.get("status") or "").strip()
    if status in _CANCELLED_STATUSES:
        return None

    if filled_from_sf:
        return "sf"

    if status in _KINGDEE_ERROR_STATUSES:
        return "internal_kingdee"
    if status in _SF_ERROR_STATUSES:
        return "sf"
    if status in _SYSTEM_ERROR_STATUSES:
        return "internal_system"

    err_text = (record.get("error_message") or "").strip()
    if status == "failed":
        by_text = _classify_error_text(err_text)
        if by_text:
            return by_text
        if not err_text and (record.get("sf_response") or "").strip():
            return "sf"
        return "unknown"

    if not err_text:
        return None

    return _classify_error_text(err_text) or "unknown"


def fill_push_error(record):
    """补齐推送失败文案并附加异常来源标识，仅影响响应展示。"""
    status = (record.get("status") or "").strip()
    filled_from_sf = False
    if status in _SF_RESPONSE_STATUSES and not (record.get("error_message") or "").strip():
        extracted = response_error(
            record.get("sf_response"), (record.get("bill_no"), record.get("erp_order"))
        )
        record["error_message"] = extracted
        filled_from_sf = bool(extracted)

    source = classify_error_source(record, filled_from_sf=filled_from_sf)
    meta = ERROR_SOURCE_META.get(source) if source else None
    record["error_source"] = source
    record["error_source_label"] = meta["label"] if meta else None
    record["error_source_hint"] = meta["hint"] if meta else None
