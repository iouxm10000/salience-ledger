"""恢复可见性回归测试。

2026-11-07 系统修复（P1）：``salience=working`` + ``must_read=True`` 且 role 不在
CORE_ORDER（note/evidence/source）时，append/build/audit 全绿却静默漏出
recovery_context。修复后这类记录必须真实可见，并由 build 强制校验兜底。

2026-11-08 复审 R4/R5（codex ``review-recovery-system-delivery-20261107-codex``、
``review-recovery-fix-proposal-q1-q6-20261108-codex``）：
- build 不得从正文用正则抓 ``id=`` 判断可见性（正文引用别的记录 id 会误过）；
  改为结构化差集：expected 从原始有效输入独立求，rendered_ids 从实际片段收集。
- manifest 必须保存「实际恢复视图」精确 ID 清单；``memory.sqlite`` 是全部
  effective records（含不进 core 的 working），不可冒充。
- receipt 不得用 ``f"id={id}" in core`` 子串匹配（foo / foo-long）、
  不得对普通 working 反复建议 build、不得把未来 valid_from 当成可渲染。
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from unittest import mock
from datetime import datetime, timedelta, timezone
from pathlib import Path

from salience_ledger.cli import main
from salience_ledger.models import MemoryRecord
from salience_ledger.store import Ledger, LedgerError


def _record(identifier: str, role: str, **overrides) -> MemoryRecord:
    data = {
        "id": identifier,
        "title": identifier,
        "text": f"text for {identifier}",
        "memory_type": "semantic",
        "role": role,
        "authority": "machine_result",
        "salience": "working",
        "status": "active",
        "importance": 90,
    }
    data.update(overrides)
    return MemoryRecord(**data)


class RecoveryVisibilityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.store = Ledger(self.root)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def append(self, item: MemoryRecord) -> str:
        source = self.store.observe(
            f"Source evidence for {item.id}", source_type="test_fixture", source_ref=self.id()
        )
        return self.store.append(replace(item, source_episode_ids=(source,)))

    def _must_read(self, identifier: str, role: str, **overrides):
        return _record(identifier, role, must_read=True, **overrides)

    def _manifest(self) -> dict:
        pointer = self.store.verify_current()
        return self.store._read_json(
            self.store.root / pointer["generation_path"] / "manifest.json"
        )

    # ---------------- 原 P1：must_read 真实可见 ----------------

    def test_must_read_note_and_evidence_are_rendered(self) -> None:
        for role in ("note", "evidence", "source", "counterexample"):
            self.append(self._must_read(f"mr-{role}", role))
        self.store.build()
        context = self.store.recovery_context()
        for role in ("note", "evidence", "source", "counterexample"):
            self.assertIn(f"id=mr-{role}", context, f"{role} must appear in recovery")
            self.assertIn(f"text for mr-{role}", context)

    def test_must_read_non_core_roles_get_own_section(self) -> None:
        self.append(self._must_read("mr-note", "note"))
        self.store.build()
        self.assertIn("## MUST_READ", self.store.recovery_context())

    def test_archived_must_read_is_not_rendered(self) -> None:
        item = self._must_read("mr-archived", "note")
        source = self.store.observe(
            "Source evidence for mr-archived", source_type="test_fixture", source_ref=self.id()
        )
        first = replace(item, source_episode_ids=(source,))
        self.store.append(first)
        # 同 id 只允许 status 转移；其余字段（含 source_episode_ids）必须完全相同
        self.store.append(replace(first, status="archived"))
        self.store.build()
        self.assertNotIn("id=mr-archived", self.store.recovery_context())

    def test_working_without_must_read_is_not_in_default_recovery(self) -> None:
        self.append(_record("plain-note", "note"))
        self.store.build()
        self.assertNotIn("id=plain-note", self.store.recovery_context())

    def test_render_core_external_api_still_returns_str(self) -> None:
        """Q4：内部 helper 增加结构化身份，外层 _render_core 仍返回 str。"""
        self.append(_record("core-intent", "user_intent", salience="core"))
        rendered = self.store._render_core(self.store.records().values())
        self.assertIsInstance(rendered, str)
        text, ids = self.store._render_core_with_ids(self.store.records().values())
        self.assertEqual(rendered, text)
        self.assertEqual(ids, {"core-intent"})

    # ---------------- R4：结构化差集，正文 id 引用不得误过 ----------------

    def test_build_refuses_when_core_record_would_be_dropped(self) -> None:
        """模拟渲染遗漏：build 必须 fail-closed，而不是发布一份缺必读的 core。"""
        self.append(_record("core-intent", "user_intent", salience="core"))
        original = Ledger._render_core_with_ids

        def dropping_render(self, records):
            text, ids = original(self, [r for r in records if r.id != "core-intent"])
            return text, ids - {"core-intent"}

        Ledger._render_core_with_ids = dropping_render
        try:
            with self.assertRaisesRegex(LedgerError, "recovery visibility violation"):
                self.store.build()
        finally:
            Ledger._render_core_with_ids = original

    def test_build_refuses_when_body_only_mentions_dropped_record_id(self) -> None:
        """codex R4 原反例：anchor 正文含 ``See id=required for details``。

        旧实现从正文正则抓 ``id=``，即使 required 整条记录未被渲染也会误判为可见。
        """
        self.append(self._must_read("required", "note"))
        self.append(
            _record(
                "anchor",
                "counterexample",
                salience="core",
                text="See id=required for details",
            )
        )
        original = Ledger._render_core_with_ids

        def dropping_render(self, records):
            text, ids = original(self, [r for r in records if r.id != "required"])
            return text, ids - {"required"}

        Ledger._render_core_with_ids = dropping_render
        try:
            with self.assertRaisesRegex(LedgerError, r"\brequired\b"):
                self.store.build()
        finally:
            Ledger._render_core_with_ids = original

    def test_manifest_holds_actual_recovery_view_not_sqlite_all(self) -> None:
        """Q4续：sqlite 存全部 effective records，manifest 只存实际恢复视图。"""
        self.append(_record("plain-working", "note"))
        self.append(self._must_read("required-note", "note"))
        self.store.build()
        manifest = self._manifest()
        self.assertEqual(manifest["recovery"]["visible_record_ids"], ["required-note"])
        self.assertEqual(
            manifest["recovery"]["core_sha256"],
            manifest["files"]["CORE_MEMORY.md"],
        )
        pointer = self.store.verify_current()
        db = self.store.root / pointer["generation_path"] / "memory.sqlite"
        with contextlib.closing(sqlite3.connect(db)) as conn:
            ids = {row[0] for row in conn.execute("select id from memories")}
        self.assertEqual(ids, {"plain-working", "required-note"})
        self.assertNotIn("plain-working", manifest["recovery"]["visible_record_ids"])

    # ---------------- R5：收据精确身份与三态 ----------------

    def test_receipt_distinguishes_saved_published_and_visible(self) -> None:
        item = self._must_read("mr-receipt", "note")
        self.append(item)
        before = self.store.recovery_receipt("mr-receipt")
        self.assertTrue(before["saved"])
        self.assertTrue(before["will_render_in_recovery"])
        self.assertTrue(before["build_required"])

        self.store.build()
        after = self.store.recovery_receipt("mr-receipt")
        self.assertEqual(after["generation_state"], "current")
        self.assertEqual(after["visibility_metadata_state"], "ok")
        self.assertTrue(after["published_generation_contains_record"])
        self.assertFalse(after["build_required"])

    def test_receipt_flags_record_that_will_never_render(self) -> None:
        self.append(_record("plain-note", "note"))
        receipt = self.store.recovery_receipt("plain-note")
        self.assertTrue(receipt["saved"])
        self.assertFalse(receipt["will_render_in_recovery"])

    def test_receipt_for_missing_record(self) -> None:
        receipt = self.store.recovery_receipt("does-not-exist")
        self.assertFalse(receipt["saved"])

    def test_receipt_uses_exact_id_not_prefix(self) -> None:
        """R5：foo 不得被 ``id=foo-long`` 子串命中。"""
        self.append(_record("foo", "note"))
        self.append(_record("foo-long", "counterexample", salience="core"))
        self.store.build()
        r = self.store.recovery_receipt("foo")
        self.assertFalse(r["will_render_in_recovery"])
        self.assertFalse(r["published_generation_contains_record"])
        self.assertEqual(r["visibility_reason"], "not_marked_core_or_must_read")

    def test_receipt_plain_working_does_not_demand_build(self) -> None:
        """R5：本来不在恢复视图的记录，build 不会让它出现，不得反复建议。"""
        self.append(_record("plain", "note"))
        self.store.build()
        for _ in range(2):
            r = self.store.recovery_receipt("plain")
            self.assertFalse(r["build_required"])
            self.assertIn("will not promote", r["build_required_reason"])

    def test_receipt_future_valid_from_is_not_yet_effective(self) -> None:
        """R5：未来 valid_from 的 must_read 不得报 will_render 或反复建议 build。"""
        future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
        self.append(self._must_read("future", "note", valid_from=future))
        self.store.build()
        r = self.store.recovery_receipt("future")
        self.assertFalse(r["will_render_in_recovery"])
        self.assertEqual(r["visibility_reason"], "not_yet_effective")
        self.assertFalse(r["published_generation_contains_record"])
        self.assertFalse(r["build_required"])

    def test_receipt_old_generation_without_visibility_metadata(self) -> None:
        """Q4续：旧代 manifest 缺 recovery 字段时必须标元数据不足，不猜测、不回退子串。"""
        self.append(self._must_read("old-gen", "note"))
        self.store.build()
        pointer = self.store.verify_current()
        gen_dir = self.store.root / pointer["generation_path"]
        manifest = self._manifest()
        manifest.pop("recovery")
        self.store._write_json_atomic(gen_dir / "manifest.json", manifest)
        pointer["manifest_sha256"] = hashlib.sha256(
            (gen_dir / "manifest.json").read_bytes()
        ).hexdigest()
        self.store._write_json_atomic(self.store.current_path, pointer)

        r = self.store.recovery_receipt("old-gen")
        self.assertEqual(r["visibility_metadata_state"], "missing_metadata")
        self.assertIsNone(r["published_generation_contains_record"])
        self.assertTrue(r["build_required"])
        self.assertIn("rebuild", r["build_required_reason"])


class PublishedVisibilityTests(unittest.TestCase):
    """F3 / codex C：当前应可见必读集合 vs 已发布代可见集合的双向差。

    时间流逝不改 source_sha256，``verify_current()`` 发现不了这两类变化；
    必须在库层共用判定，让 context / recovery_context / receipt / 入口 / hook
    得到同一事实。
    """

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.store = Ledger(Path(self.temporary.name))
        self.t0 = datetime.now(timezone.utc).replace(microsecond=0)
        self.t1 = self.t0 + timedelta(hours=2)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _add(self, identifier: str, **overrides) -> None:
        source = self.store.observe(
            f"Source for {identifier}", source_type="test_fixture", source_ref=self.id()
        )
        data = {
            "id": identifier,
            "title": identifier,
            "text": f"body-{identifier}",
            "memory_type": "semantic",
            "role": "note",
            "authority": "machine_result",
            "salience": "working",
            "status": "active",
            "source_episode_ids": (source,),
        }
        data.update(overrides)
        self.store.append(MemoryRecord(**data))

    def test_expired_must_read_is_stale_published_minus_expected(self) -> None:
        self._add("expires", must_read=True,
                  valid_to=(self.t0 + timedelta(hours=1)).isoformat())
        self.store.build()
        self.assertEqual(self.store.published_visibility_state(at=self.t0)["state"], "CONSISTENT")
        state = self.store.published_visibility_state(at=self.t1)
        self.assertEqual(state["state"], "STALE")
        self.assertEqual(state["stale_ids"], ["expires"])
        self.assertEqual(state["missing_ids"], [])

    def test_future_activation_is_expected_minus_published(self) -> None:
        """codex 反例：没有过期规则，但未来生效的必读尚未发布，也不能成功恢复。"""
        self._add("future", must_read=True,
                  valid_from=(self.t0 + timedelta(hours=1)).isoformat())
        self.store.build()
        state = self.store.published_visibility_state(at=self.t1)
        self.assertEqual(state["state"], "STALE")
        self.assertEqual(state["missing_ids"], ["future"])
        self.assertEqual(state["stale_ids"], [])
        self.assertNotIn("future", state["published_ids"])

    def test_plain_working_expiry_does_not_mark_snapshot_stale(self) -> None:
        """普通非必读 working 的时间变化不进必读集合，不得误报刷新。"""
        self._add("plain", valid_to=(self.t0 + timedelta(hours=1)).isoformat())
        self.store.build()
        self.assertEqual(self.store.published_visibility_state(at=self.t0)["state"], "CONSISTENT")
        self.assertEqual(self.store.published_visibility_state(at=self.t1)["state"], "CONSISTENT")

    def test_recovery_context_refuses_stale_published_view(self) -> None:
        self._add("future", must_read=True,
                  valid_from=(self.t0 + timedelta(hours=1)).isoformat())
        self.store.build()
        with self.assertRaisesRegex(LedgerError, "rebuild required"):
            self.store.recovery_context(at=self.t1)

    def test_receipt_reports_rebuild_for_stale_snapshot(self) -> None:
        self._add("expires", must_read=True,
                  valid_to=(self.t0 + timedelta(hours=1)).isoformat())
        self.store.build()
        receipt = self.store.recovery_receipt("expires", at=self.t1)
        self.assertEqual(receipt["published_visibility_state"], "STALE")
        self.assertTrue(receipt["build_required"])
        self.assertIn("rebuild required", receipt["build_required_reason"])

    def test_assert_published_visibility_passes_when_consistent(self) -> None:
        self._add("baseline", must_read=True)
        self.store.build()
        state = self.store.assert_published_visibility(at=self.t0)
        self.assertEqual(state["state"], "CONSISTENT")
        self.assertIn("# Salience Ledger Core Memory", self.store.recovery_context(at=self.t0))

    def test_missing_visibility_metadata_is_reported(self) -> None:
        """旧代 manifest 无 recovery 字段：不可猜、不可回退子串匹配。"""
        self._add("baseline", must_read=True)
        self.store.build()
        pointer = self.store.verify_current()
        gen_dir = self.store.root / pointer["generation_path"]
        manifest = self.store._read_json(gen_dir / "manifest.json")
        manifest.pop("recovery")
        self.store._write_json_atomic(gen_dir / "manifest.json", manifest)
        pointer["manifest_sha256"] = hashlib.sha256(
            (gen_dir / "manifest.json").read_bytes()
        ).hexdigest()
        self.store._write_json_atomic(self.store.current_path, pointer)
        state = self.store.published_visibility_state(at=self.t0)
        self.assertEqual(state["state"], "METADATA_MISSING")
        receipt = self.store.recovery_receipt("baseline", at=self.t0)
        self.assertEqual(receipt["visibility_metadata_state"], "missing_metadata")
        self.assertTrue(receipt["build_required"])



class PublishedViewBindingTests(unittest.TestCase):
    """B2(1)：验证与读取必须绑定同一份发布视图，不得验证 P1 却读回过期 P0。"""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.store = Ledger(Path(self.temporary.name))
        self.t0 = datetime.now(timezone.utc).replace(microsecond=0)
        self.t1 = self.t0 + timedelta(hours=2)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def _add(self, identifier: str, **overrides) -> None:
        source = self.store.observe(
            f"Source for {identifier}", source_type="test_fixture", source_ref=self.id()
        )
        data = {
            "id": identifier, "title": identifier, "text": f"body-{identifier}",
            "memory_type": "semantic", "role": "note", "authority": "machine_result",
            "salience": "working", "status": "active", "source_episode_ids": (source,),
        }
        data.update(overrides)
        self.store.append(MemoryRecord(**data))

    def test_stale_published_view_fails_closed_without_republish(self) -> None:
        """未重发布时，规则到期使 P0 视图 STALE，恢复必须 fail-closed。"""
        marker = "EXPIRED_BODY_MUST_NOT_BE_RETURNED"
        self._add("expires", must_read=True, text=marker,
                  valid_to=(self.t0 + timedelta(hours=1)).isoformat())
        self.store.build()
        self.assertIn(marker, self.store.recovery_context(at=self.t0))
        with self.assertRaises(LedgerError):
            self.store.recovery_context(at=self.t1)

    def _late_republish_case(self, *, legacy: bool) -> dict:
        """codex P2(1) 修正后的交错夹具：单次触发、避开 build 递归。

        - 挂点从 ``_recovery_expected_ids`` 移到 ``published_visibility_state``
          入口；build 不回调该方法，因此不会重入、不会抛 immutable 异常。
        - 不追加源事件：只把冻结时钟从 T0 推到 T1，让 ``valid_to`` 到期后由
          合法写者重新 build 出 P1（时间-only 重发布）。
        - ``legacy=True`` 复现 B2 前实现：先存 P0 身份、验证 P1、却按 P0 读正文，
          用作「夹具确有检出能力」的旧实现负控。
        """
        marker = "EXPIRED_BODY_MUST_NOT_BE_RETURNED"
        clock = {"now": self.t0.isoformat().replace("+00:00", "Z")}
        t1_str = self.t1.isoformat().replace("+00:00", "Z")
        state = {"calls": 0, "writer_ok": False, "p0": None, "p1": None,
                 "view_gen": None, "core": ""}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with mock.patch("salience_ledger.store.utc_now",
                            lambda: clock["now"]):
                led = Ledger(root)
                obs = led.observe("fixture", source_type="test_fixture",
                                  source_ref=self.id())
                led.append(MemoryRecord(
                    id="expires", title="expires", text=marker,
                    memory_type="semantic", role="note",
                    authority="machine_result", salience="working",
                    status="active", must_read=True,
                    valid_to=(self.t0 + timedelta(hours=1)).isoformat(),
                    source_episode_ids=(obs,)))
                led.build()
                state["p0"] = led.verify_current()["generation_id"]
                self.assertIn(marker, led.recovery_context(at=self.t0))

                original_view = Ledger.published_visibility_state

                def interleave(led_self, at=None):
                    state["calls"] += 1
                    if state["calls"] == 1 and not state["writer_ok"]:
                        clock["now"] = t1_str
                        writer = Ledger(root)  # 同一 root 的独立合法写者
                        writer.build()         # 不追加源事件，只因时效换代
                        state["writer_ok"] = True
                        state["p1"] = writer.verify_current()["generation_id"]
                    view = original_view(led_self, at=at)
                    if state["view_gen"] is None:
                        state["view_gen"] = view.get("generation_id")
                    return view

                with mock.patch.object(Ledger, "published_visibility_state",
                                       interleave):
                    if legacy:
                        p0_pointer = led.verify_current()
                        led.assert_published_visibility(at=self.t1)
                        state["core"] = (
                            root / p0_pointer["generation_path"] / "CORE_MEMORY.md"
                        ).read_text(encoding="utf-8")
                    else:
                        state["core"] = led.recovery_context(at=self.t1)
        return state

    def test_expired_body_never_returned_even_with_late_writer(self) -> None:
        """B2(1)：验证 P1 就必须读 P1；并用旧实现负控证明夹具不是假通过。"""
        marker = "EXPIRED_BODY_MUST_NOT_BE_RETURNED"
        new = self._late_republish_case(legacy=False)
        self.assertTrue(new["writer_ok"], "合法写者必须成功完成重发布")
        self.assertEqual(new["calls"], 1, "交错必须单次触发且不重入")
        self.assertNotEqual(new["p0"], new["p1"], "必须确实换代 P0 -> P1")
        self.assertEqual(new["view_gen"], new["p1"], "验证与读取必须绑定同一代 P1")
        self.assertNotIn(marker, new["core"], "不得验证 P1 却回吐过期 P0 正文")

        legacy = self._late_republish_case(legacy=True)
        self.assertTrue(legacy["writer_ok"])
        self.assertIn(
            marker, legacy["core"],
            "旧实现负控：同一时序必须先回吐过期 P0，夹具才具备检出能力",
        )
        self.assertNotEqual(new["core"], legacy["core"])

    def test_published_view_binds_generation_and_core_text(self) -> None:
        self._add("baseline", must_read=True)
        self.store.build()
        view = self.store.published_visibility_state(at=self.t0)
        self.assertEqual(view["state"], "CONSISTENT")
        self.assertEqual(view["generation_id"], self.store.verify_current()["generation_id"])
        self.assertIn("baseline", view["core_text"])
        self.assertEqual(
            hashlib.sha256(view["core_text"].encode("utf-8")).hexdigest(),
            view["core_sha256"],
        )
        self.assertIn("baseline", view["visible_ids"])

    def test_recovery_search_uses_the_captured_generation(self) -> None:
        self._add("baseline", must_read=True)
        self._add("first-match", text="needle")
        first = self.store.build()["generation_id"]
        capture = self.store.assert_published_visibility

        def republish_after_capture(at=None):
            view = capture(at=at)
            self._add("second-match", text="needle")
            self.assertNotEqual(first, self.store.build()["generation_id"])
            return view

        with mock.patch.object(
            self.store, "assert_published_visibility", side_effect=republish_after_capture
        ):
            recovered = self.store.recovery_context("needle")

        self.assertIn("id=baseline", recovered)
        self.assertIn("[first-match]", recovered)
        self.assertNotIn("[second-match]", recovered)
        self.assertIn("second-match", {item["id"] for item in self.store.search("needle")})

    def test_event_append_between_verification_and_capture_is_drift(self) -> None:
        self._add("baseline", must_read=True)
        self.store.build()
        verify = self.store.verify_current

        def append_after_verify():
            pointer = verify()
            self._add("new-note")
            return pointer

        with mock.patch.object(self.store, "verify_current", side_effect=append_after_verify):
            view = self.store.published_visibility_state()

        self.assertEqual(view["state"], "DRIFT")

    def test_cli_build_reports_the_generation_built(self) -> None:
        self._add("baseline", must_read=True)
        stdout, stderr = io.StringIO(), io.StringIO()
        with (
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
            mock.patch.object(
                Ledger, "published_visibility_state", side_effect=AssertionError("second read")
            ),
        ):
            result = main(["--root", str(self.store.root), "build"])

        self.assertEqual(result, 0)
        manifest = json.loads(stdout.getvalue())
        self.assertIn(manifest["generation_id"], stderr.getvalue())
        self.assertIn("published_visibility=CONSISTENT", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
