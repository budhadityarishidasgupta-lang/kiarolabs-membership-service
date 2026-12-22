"""Isolated deadline regression tests for the VR MVP; no database needed."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch


def load_repo():
    database = types.ModuleType("app.database")
    database.get_connection = lambda: None
    canonical = types.ModuleType("app.repositories.vr_repository")
    for name in (
        "get_active_vr_papers",
        "get_vr_answers_for_paper",
        "get_vr_questions_for_paper",
        "normalize_vr_paper_code",
    ):
        setattr(canonical, name, lambda *args: None)
    path = Path(__file__).resolve().parents[1] / "app" / "vr_mvp" / "repository.py"
    spec = importlib.util.spec_from_file_location("vr_deadline_under_test", path)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"app.database": database, "app.repositories.vr_repository": canonical}):
        spec.loader.exec_module(module)
    return module


class FakeCursor:
    def __init__(self, rows=(), selected=()):
        self.rows = iter(rows)
        self.selected = selected
        self.calls = []
        self.closed = False

    def execute(self, sql, params=()):
        self.calls.append((" ".join(sql.split()), params))

    def fetchone(self):
        return next(self.rows)

    def fetchall(self):
        return self.selected

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, rows=(), selected=()):
        self.cur = FakeCursor(rows, selected)
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class DeadlineTests(unittest.TestCase):
    def setUp(self):
        self.repo = load_repo()
        self.repo.get_result = lambda session_id, user_id: {"session_id": session_id}
        self.repo.get_vr_answers_for_paper = lambda _: [
            {"question_number": n, "correct_answer": "A"} for n in range(1, 36)
        ]

    def connection(self, rows, selected=()):
        conn = FakeConnection(rows, selected)
        self.repo.get_connection = lambda: conn
        return conn

    def assert_lock_before_clock(self, conn):
        self.assertIn("FOR UPDATE", conn.cur.calls[0][0])
        self.assertIn("clock_timestamp()", conn.cur.calls[1][0])
        self.assertEqual(conn.cur.calls[1][1], (7, 42))

    def test_expired_answer_rejected_without_write(self):
        conn = self.connection([("IN_PROGRESS",), (True,)])
        with self.assertRaisesRegex(ValueError, "expired"):
            self.repo.save_answer(7, 42, 1, "A")
        self.assert_lock_before_clock(conn)
        self.assertEqual(len(conn.cur.calls), 2)
        self.assertEqual((conn.commits, conn.rollbacks), (0, 1))

    def test_valid_answer_saved(self):
        conn = self.connection([("IN_PROGRESS",), (False,)])
        self.repo.save_answer(7, 42, 1, " a ")
        self.assert_lock_before_clock(conn)
        self.assertIn("INSERT INTO vr_test_session_answers", conn.cur.calls[2][0])
        self.assertEqual(conn.cur.calls[2][1], (7, 1, "A"))
        self.assertEqual(conn.commits, 1)

    def test_missing_session_rejected_before_clock(self):
        conn = self.connection([None])
        with self.assertRaisesRegex(ValueError, "not active"):
            self.repo.save_answer(7, 42, 1, "A")
        self.assertEqual(len(conn.cur.calls), 1)
        self.assertEqual(conn.commits, 0)

    def test_early_timeout_rejected(self):
        conn = self.connection([("P", "IN_PROGRESS"), (False,)])
        with self.assertRaisesRegex(ValueError, "time remains"):
            self.repo.submit_session(7, 42, timed_out=True)
        self.assert_lock_before_clock(conn)
        self.assertEqual(len(conn.cur.calls), 2)
        self.assertEqual((conn.commits, conn.rollbacks), (0, 1))

    def assert_final_status(self, expired, requested_timeout, expected):
        conn = self.connection([("P", "IN_PROGRESS"), (expired,)], [(1, "A")])
        self.repo.submit_session(7, 42, timed_out=requested_timeout)
        self.assert_lock_before_clock(conn)
        updates = [args for sql, args in conn.cur.calls if sql.startswith("UPDATE vr_test_sessions")]
        attempts = [args for sql, args in conn.cur.calls if sql.startswith("INSERT INTO vr_attempts")]
        self.assertEqual(updates, [(expected, 1, 7)])
        self.assertEqual(len(attempts), 35)
        self.assertEqual(conn.commits, 1)

    def test_normal_submit_before_deadline(self):
        self.assert_final_status(False, False, "SUBMITTED")

    def test_normal_submit_after_deadline_marks_timeout(self):
        self.assert_final_status(True, False, "TIMED_OUT")

    def test_explicit_timeout_after_deadline(self):
        self.assert_final_status(True, True, "TIMED_OUT")

    def test_repeat_finalization_has_no_attempt_write(self):
        conn = self.connection([("P", "TIMED_OUT")])
        self.repo.submit_session(7, 42, timed_out=True)
        self.assertEqual(len(conn.cur.calls), 1)
        self.assertEqual(conn.commits, 0)

    def test_terminal_answer_is_rejected(self):
        conn = self.connection([("SUBMITTED",)])
        with self.assertRaisesRegex(ValueError, "not active"):
            self.repo.save_answer(7, 42, 1, "A")
        self.assertEqual(len(conn.cur.calls), 1)
        self.assertEqual(conn.commits, 0)


if __name__ == "__main__":
    unittest.main()
