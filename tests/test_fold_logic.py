"""折叠规则的纯逻辑单测：漏计/重计/倒退/迟到的防护核心。"""

import pytest

from app.coordinator import SampleRejected, Slot, fold_sample


def make_slot():
    return Slot(slot_id="a", name="instance-a",
                base_url="http://invalid", expected_generation=3)


def test_first_sample_records_value():
    slot = make_slot()
    fold_sample(slot, 3, 7)
    assert slot.last_value == 7
    assert slot.last_generation == 3
    assert slot.contribution() == 7  # carried(0) + last(7)


def test_repeated_same_generation_is_idempotent_not_double_counted():
    slot = make_slot()
    fold_sample(slot, 3, 5)
    fold_sample(slot, 3, 5)   # 完全相同的迟到/重复响应
    fold_sample(slot, 3, 9)   # 同代号后续进展
    assert slot.last_value == 9
    assert slot.contribution() == 9  # 绝不会变成 5+5+9


def test_stale_generation_sample_is_rejected_and_state_unchanged():
    slot = make_slot()
    fold_sample(slot, 3, 10)
    before = slot.snapshot()
    # 旧代号（replace 之后才到达的迟到响应），且带了很大的值
    with pytest.raises(SampleRejected):
        fold_sample(slot, 2, 999)
    # 未来代号也拒绝（串台/伪造）
    with pytest.raises(SampleRejected):
        fold_sample(slot, 4, 1)
    assert slot.snapshot() == before


def test_counter_regression_is_rejected():
    slot = make_slot()
    fold_sample(slot, 3, 10)
    before = slot.snapshot()
    with pytest.raises(SampleRejected):
        fold_sample(slot, 3, 9)  # 计数器倒退
    assert slot.snapshot() == before
    assert slot.contribution() == 10


def test_contribution_ignores_current_part_when_generation_mismatched():
    slot = make_slot()
    fold_sample(slot, 3, 10)
    # 模拟 replace 临界区已经 reset 但新代号尚未采样的窗口
    slot.carried += 10
    slot.last_value = 0
    slot.last_generation = None
    slot.expected_generation = 4
    # 总数保持 10，不会掉成 0
    assert slot.contribution() == 10
    # 新代号采样后继续累加
    fold_sample(slot, 4, 3)
    assert slot.contribution() == 13  # 旧 10 已 carry + 新 3


def test_site_total_never_goes_backwards_through_rollover_bookkeeping():
    """直接驱动 slot 账本，模拟替换折叠序列，验证全站总数单调。"""
    slot = make_slot()
    total_log = []

    def site_total():
        return slot.contribution()

    fold_sample(slot, 3, 12)
    total_log.append(site_total())
    # 替换临界区：折叠 + 清零 + 新代号
    slot.carried += slot.last_value
    slot.last_value = 0
    slot.last_generation = None
    slot.expected_generation = 4
    total_log.append(site_total())  # 临界区后仍是 12，不掉零
    fold_sample(slot, 4, 5)
    total_log.append(site_total())  # 17
    fold_sample(slot, 4, 8)
    total_log.append(site_total())  # 20
    assert total_log == [12, 12, 17, 20]
    assert all(b >= a for a, b in zip(total_log, total_log[1:]))
