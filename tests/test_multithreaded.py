#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""
Integration tests for the multi-threaded reader/writer dispatch (0.8.0).

Tests verify:
  1. schemaVersion and additive capabilities are present in hello response
  2. Reader thread handles search/stats/filterNewMessages correctly after init
  3. Writer thread handles indexBatch/removeBatch correctly after init
  4. Concurrent dispatch: interleaved read/write calls all return correct responses
  5. Clear: writer deletes and recreates the DB files, reader sees empty results;
     a clear that can't delete the files answers an error
  6. Memory operations work through the same dispatch

Run:
  cd tabmail-native-fts
  cargo build --release
  TABMAIL_RUST_FTS_HELPER=./target/release/fts_helper python3 -m pytest tests/test_multithreaded.py -v
  # or
  TABMAIL_RUST_FTS_HELPER=./target/release/fts_helper python3 tests/test_multithreaded.py
"""

import json
import os
import queue
import shutil
import sqlite3
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from tests.waits import wait_s


def _send_message(proc, message):
    encoded = json.dumps(message).encode("utf-8")
    proc.stdin.write(struct.pack("=I", len(encoded)))
    proc.stdin.write(encoded)
    proc.stdin.flush()


def _frames(proc):
    """The helper's replies, read by a thread of their own: `select` takes no pipe on Windows."""
    frames = getattr(proc, "_frames", None)
    if frames is None:
        frames = proc._frames = queue.Queue()

        def pump():
            try:
                while True:
                    raw_length = proc.stdout.read(4)
                    if len(raw_length) < 4:
                        break
                    frames.put(proc.stdout.read(struct.unpack("=I", raw_length)[0]))
            except (OSError, ValueError):
                pass
            frames.put(None)

        threading.Thread(target=pump, daemon=True).start()
    return frames


def _read_message(proc, timeout_seconds=wait_s(120)):
    """Read a native messaging response. Raises on timeout or EOF."""
    frames = _frames(proc)
    try:
        message_bytes = frames.get(timeout=timeout_seconds)
    except queue.Empty:
        raise TimeoutError(f"No response within {timeout_seconds}s")
    if message_bytes is None:
        frames.put(None)
        raise EOFError("Process closed stdout (EOF)")
    return json.loads(message_bytes.decode("utf-8"))


def _read_all_responses(proc, expected_count, timeout_seconds=wait_s(60)):
    """Read multiple responses (possibly out of order). Returns dict keyed by id."""
    responses = {}
    deadline = time.time() + timeout_seconds
    while len(responses) < expected_count:
        remaining = deadline - time.time()
        if remaining <= 0:
            raise TimeoutError(
                f"Only got {len(responses)}/{expected_count} responses within {timeout_seconds}s. "
                f"Got ids: {list(responses.keys())}"
            )
        resp = _read_message(proc, timeout_seconds=remaining)
        resp_id = resp.get("id")
        if resp_id:
            responses[resp_id] = resp
    return responses


# Unrelated messages so a fixture's search term is rare in the index. In a
# corpus of a few messages that all contain the term, bm25 scores it near zero,
# and with embeddings on the hybrid merge drops the match below MIN_SCORE.
FILLER_COUNT = 20


def _filler_rows(prefix):
    return [
        {
            "msgId": f"{prefix}-filler-{i}",
            "subject": f"Lunch order {i}",
            "from_": f"cafe{i}@example.com",
            "to_": "office@example.com",
            "body": f"Sandwich and soup options for day {i}.",
            "dateMs": 1700000000000 + i * 1000,
            "hasAttachments": False,
        }
        for i in range(FILLER_COUNT)
    ]


class TestMultiThreadedDispatch(unittest.TestCase):
    """Integration tests for multi-threaded reader/writer dispatch."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="fts_mt_test_")
        self.rust_helper_path = os.environ.get("TABMAIL_RUST_FTS_HELPER")

        if not self.rust_helper_path:
            self.skipTest("TABMAIL_RUST_FTS_HELPER not set (build Rust binary and set env var)")

        self.rust_helper_path = str(Path(self.rust_helper_path).resolve())
        if not Path(self.rust_helper_path).exists():
            self.skipTest(f"Rust helper not found: {self.rust_helper_path}")

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _start_process(self):
        # Without --log-dir it writes to ~/.tabmail/logs and pushes the logs of the helper in use out of there.
        return subprocess.Popen(
            [self.rust_helper_path, "--log-dir", os.path.join(self.temp_dir, "logs")],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,  # nobody reads it here, and a full pipe would stop the helper
        )

    def _hello_and_init(self, proc):
        """Run hello + init handshake, return hello result."""
        _send_message(proc, {"id": "h1", "method": "hello", "params": {"addonVersion": "1.3.0"}})
        hello_resp = _read_message(proc)
        self.assertIn("result", hello_resp, f"hello failed: {hello_resp}")

        _send_message(proc, {"id": "h2", "method": "init", "params": {"profilePath": self.temp_dir}})
        init_resp = _read_message(proc)
        self.assertIn("result", init_resp, f"init failed: {init_resp}")
        self.assertTrue(init_resp["result"]["ok"])

        return hello_resp

    def _index_filler(self, proc, prefix):
        _send_message(proc, {"id": f"{prefix}-filler", "method": "indexBatch", "params": {"rows": _filler_rows(prefix)}})
        resp = _read_message(proc)
        self.assertIn("result", resp, f"filler indexBatch failed: {resp}")
        self.assertEqual(resp["result"]["count"], FILLER_COUNT)

    def _stop_process(self, proc):
        try:
            proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=wait_s(10))
        except Exception:
            proc.kill()
            proc.wait(timeout=wait_s(10))
        try:
            proc.stdout.close()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Test 1: schemaVersion in hello response
    # ------------------------------------------------------------------
    def test_hello_includes_schema_version(self):
        """hello response must include schemaVersion (integer >= 1)."""
        proc = self._start_process()
        try:
            hello_resp = self._hello_and_init(proc)
            result = hello_resp["result"]

            self.assertIn("schemaVersion", result, "hello response missing schemaVersion")
            self.assertIsInstance(result["schemaVersion"], int)
            self.assertGreaterEqual(result["schemaVersion"], 1)

            self.assertRegex(result["hostVersion"], r"^\d+\.\d+\.\d+$")
            self.assertTrue(result["capabilities"]["folderMembershipV1"])
        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 2: Basic reader/writer dispatch after init
    # ------------------------------------------------------------------
    def test_reader_writer_basic(self):
        """After init, reader (stats/search) and writer (indexBatch) both work."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            ts = str(int(time.time() * 1000))
            self._index_filler(proc, f"mt-basic-{ts}")

            # Writer: index some data
            rows = [
                {
                    "msgId": f"mt-basic-{i}-{ts}",
                    "subject": f"Email about project planning number {i}",
                    "from_": f"user{i}@test.com",
                    "to_": "team@test.com",
                    "body": f"Discussion about project milestones and deadlines {i}.",
                    "dateMs": 1700000000000 + i * 1000000,
                    "hasAttachments": False,
                }
                for i in range(3)
            ]
            _send_message(proc, {"id": "w1", "method": "indexBatch", "params": {"rows": rows}})
            resp = _read_message(proc)
            self.assertIn("result", resp, f"indexBatch failed: {resp}")
            self.assertEqual(resp["result"]["count"], 3)

            # Reader: stats
            _send_message(proc, {"id": "r1", "method": "stats", "params": {}})
            resp = _read_message(proc)
            self.assertIn("result", resp, f"stats failed: {resp}")
            self.assertEqual(resp["result"]["docs"], 3 + FILLER_COUNT)

            # Reader: search
            _send_message(proc, {"id": "r2", "method": "search", "params": {"q": "milestones", "limit": 10}})
            resp = _read_message(proc)
            self.assertIn("result", resp, f"search failed: {resp}")
            self.assertIsInstance(resp["result"], list)
            self.assertGreater(len(resp["result"]), 0)

            # Reader: filterNewMessages
            _send_message(proc, {
                "id": "r3", "method": "filterNewMessages",
                "params": {"rows": [
                    {"msgId": f"mt-basic-0-{ts}"},  # exists
                    {"msgId": f"mt-new-{ts}"},       # new
                ]}
            })
            resp = _read_message(proc)
            self.assertIn("result", resp, f"filterNewMessages failed: {resp}")
            self.assertEqual(resp["result"]["newCount"], 1)
            self.assertEqual(resp["result"]["skippedCount"], 1)

        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 3: Concurrent dispatch — interleaved reads and writes
    # ------------------------------------------------------------------
    def test_concurrent_dispatch(self):
        """Send multiple read and write requests rapidly, verify all responses arrive."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)

            # First, index some data so search has something to find
            ts = str(int(time.time() * 1000))
            self._index_filler(proc, f"mt-seed-{ts}")
            seed_rows = [
                {
                    "msgId": f"mt-seed-{i}-{ts}",
                    "subject": f"Quarterly report discussion {i}",
                    "from_": f"exec{i}@corp.com",
                    "to_": "board@corp.com",
                    "body": f"Please review the quarterly earnings report for Q{i+1}.",
                    "dateMs": 1700000000000 + i * 1000000,
                    "hasAttachments": False,
                }
                for i in range(5)
            ]
            _send_message(proc, {"id": "seed", "method": "indexBatch", "params": {"rows": seed_rows}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["count"], 5)

            # Now fire off a batch of interleaved read+write requests rapidly
            # Write: index more data (goes to writer thread)
            more_rows = [
                {
                    "msgId": f"mt-more-{i}-{ts}",
                    "subject": f"Budget allocation for department {i}",
                    "from_": f"finance{i}@corp.com",
                    "to_": "cfo@corp.com",
                    "body": f"Requesting budget increase for department {i} operations.",
                    "dateMs": 1700010000000 + i * 1000000,
                    "hasAttachments": False,
                }
                for i in range(10)
            ]
            _send_message(proc, {"id": "c-w1", "method": "indexBatch", "params": {"rows": more_rows}})

            # Read: search (goes to reader thread — should not be blocked by indexBatch)
            _send_message(proc, {"id": "c-r1", "method": "search", "params": {"q": "quarterly", "limit": 10}})

            # Read: stats
            _send_message(proc, {"id": "c-r2", "method": "stats", "params": {}})

            # Read: debugSample
            _send_message(proc, {"id": "c-r3", "method": "debugSample", "params": {}})

            # Collect all 4 responses (may arrive out of order in multi-threaded mode)
            responses = _read_all_responses(proc, expected_count=4, timeout_seconds=wait_s(30))

            # Verify all responses are present and successful
            self.assertIn("c-w1", responses, "Missing indexBatch response")
            self.assertIn("c-r1", responses, "Missing search response")
            self.assertIn("c-r2", responses, "Missing stats response")
            self.assertIn("c-r3", responses, "Missing debugSample response")

            # Writer result
            self.assertIn("result", responses["c-w1"])
            self.assertEqual(responses["c-w1"]["result"]["count"], 10)

            # Reader results
            self.assertIn("result", responses["c-r1"])
            self.assertIsInstance(responses["c-r1"]["result"], list)
            self.assertGreater(len(responses["c-r1"]["result"]), 0, "search should find 'quarterly' results")

            self.assertIn("result", responses["c-r2"])
            # Stats should show at least the 5 seed rows (10 more may or may not be visible
            # depending on WAL visibility timing)
            self.assertGreaterEqual(responses["c-r2"]["result"]["docs"], 5)

            self.assertIn("result", responses["c-r3"])
            self.assertIsInstance(responses["c-r3"]["result"], list)

        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 4: Clear → reader reopens connection
    # ------------------------------------------------------------------
    def test_reads_after_a_clear_see_the_empty_database(self):
        """After clear (writer), the reader sees the empty database."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)

            # Index some data
            ts = str(int(time.time() * 1000))
            rows = [
                {
                    "msgId": f"mt-clear-{i}-{ts}",
                    "folderId": "account:/ClearTest",
                    "subject": f"Test email {i}",
                    "from_": f"user{i}@test.com",
                    "to_": "team@test.com",
                    "body": f"Content for test email {i}.",
                    "dateMs": 1700000000000,
                    "hasAttachments": False,
                }
                for i in range(3)
            ]
            _send_message(proc, {"id": "c1", "method": "indexBatch", "params": {"rows": rows}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["count"], 3)

            # Verify data exists
            _send_message(proc, {"id": "c2", "method": "stats", "params": {}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["docs"], 3)

            # Clear (goes to writer thread, signals reader to reopen)
            _send_message(proc, {"id": "c3", "method": "clear", "params": {}})
            resp = _read_message(proc)
            self.assertIn("result", resp, f"clear failed: {resp}")
            self.assertTrue(resp["result"]["ok"])

            # Stats after clear (reader should have reopened and see empty DB)
            _send_message(proc, {"id": "c4", "method": "stats", "params": {}})
            resp = _read_message(proc)
            self.assertIn("result", resp, f"stats after clear failed: {resp}")
            self.assertEqual(resp["result"]["docs"], 0, "Reader should see 0 docs after clear")

            _send_message(proc, {
                "id": "c4-membership",
                "method": "listFolderMembership",
                "params": {"folderId": "account:/ClearTest", "limit": 10},
            })
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["msgIds"], [])

            _send_message(proc, {
                "id": "c4-membership-state",
                "method": "listFolderMembershipState",
                "params": {"limit": 10},
            })
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["entries"], [])

            _send_message(proc, {
                "id": "c4-membership-summary",
                "method": "folderMembershipSummary",
                "params": {"folderIds": [], "trustedAccountIds": []},
            })
            resp = _read_message(proc)
            self.assertEqual(
                resp["result"],
                {"ok": True, "ownerlessRows": 0, "strayTrustedRows": 0, "strayUntrustedRows": 0},
            )

            # Search after clear
            _send_message(proc, {"id": "c5", "method": "search", "params": {"q": "test", "limit": 10}})
            resp = _read_message(proc)
            self.assertIn("result", resp, f"search after clear failed: {resp}")
            self.assertIsInstance(resp["result"], list)
            self.assertEqual(len(resp["result"]), 0, "Search should return empty after clear")

            # Index again after clear (verify write path still works)
            new_rows = [
                {
                    "msgId": f"mt-after-clear-{ts}",
                    "subject": "Post-clear email",
                    "from_": "user@test.com",
                    "to_": "team@test.com",
                    "body": "This was indexed after clear.",
                    "dateMs": 1700000000000,
                    "hasAttachments": False,
                }
            ]
            _send_message(proc, {"id": "c6", "method": "indexBatch", "params": {"rows": new_rows}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["count"], 1)

            # Verify new data visible to reader
            _send_message(proc, {"id": "c7", "method": "stats", "params": {}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["docs"], 1)

        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 5: Memory clear → reader reopens memory connection
    # ------------------------------------------------------------------
    def test_memory_clear_reopen(self):
        """After memoryClear, the reader sees the empty memory database."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)

            # Index memory entries
            ts = str(int(time.time() * 1000))
            rows = [
                {
                    "memId": f"mt-mem-{i}-{ts}",
                    "role": "user",
                    "content": f"Memory entry about topic {i}",
                    "sessionId": f"session-{ts}",
                    "dateMs": 1700000000000 + i * 1000000,
                    "turnIndex": i,
                }
                for i in range(3)
            ]
            _send_message(proc, {"id": "m1", "method": "memoryIndexBatch", "params": {"rows": rows}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["count"], 3)

            # Verify via reader
            _send_message(proc, {"id": "m2", "method": "memoryStats", "params": {}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["docs"], 3)

            # Memory clear
            _send_message(proc, {"id": "m3", "method": "memoryClear", "params": {}})
            resp = _read_message(proc)
            self.assertTrue(resp["result"]["ok"])

            # Reader should see empty after memoryClear
            _send_message(proc, {"id": "m4", "method": "memoryStats", "params": {}})
            resp = _read_message(proc)
            self.assertEqual(resp["result"]["docs"], 0, "Reader should see 0 memory docs after memoryClear")

        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Clear deletes the files, or says it could not
    # ------------------------------------------------------------------
    CLEAR_CASES = {
        "email": ("indexBatch", "clear", "dbPath", "stats", "search"),
        "memory": ("memoryIndexBatch", "memoryClear", "memoryDbPath", "memoryStats", "memorySearch"),
    }

    def _clear_rows(self, kind, secret, prefix="clear", filler=True):
        now = int(time.time() * 1000)
        if kind == "memory":
            return [{"memId": f"{prefix}-{i}", "role": "user", "content": f"{secret} {i}", "sessionId": "clear-session",
                     "dateMs": now - i * 60_000, "turnIndex": i} for i in range(3)]
        return [{"msgId": f"{prefix}-mail-{i}", "folderId": "account:/ClearTest", "subject": f"Subject {i}",
                 "from_": f"sender{i}@example.com", "to_": "team@example.com", "body": f"{secret} {i}",
                 "dateMs": now - i * 60_000, "hasAttachments": False} for i in range(3)] + (_filler_rows(prefix) if filler else [])

    def _rpc(self, proc, method, params=None):
        self._seq = getattr(self, "_seq", 0) + 1
        _send_message(proc, {"id": f"q{self._seq}", "method": method, "params": params or {}})
        resp = _read_message(proc)
        self.assertEqual(resp.get("id"), f"q{self._seq}")
        return resp

    def _secret_in_files(self, db_path, secret):
        files = [f for f in db_path.parent.iterdir() if f.name.startswith(db_path.name)]
        return any(secret.encode("utf-8") in f.read_bytes() for f in files)

    def _docs_after_restart(self, docs_method):
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            return self._rpc(proc, docs_method)["result"]["docs"]
        finally:
            self._stop_process(proc)

    def _check_clear_deletes_the_files_while_the_reader_has_them_open(self, kind):
        index_method, clear_method, path_key, docs_method, search_method = self.CLEAR_CASES[kind]
        secret = "harbour invoice walrus"
        rows = self._clear_rows(kind, secret)
        proc = self._start_process()
        try:
            self.assertIn("result", self._rpc(proc, "hello", {"addonVersion": "1.3.0"}))
            db_path = Path(self._rpc(proc, "init", {"profilePath": self.temp_dir})["result"][path_key])
            self.assertEqual(self._rpc(proc, index_method, {"rows": rows})["result"]["count"], len(rows))
            # The reader has read the files, so its connection holds them open.
            found = self._rpc(proc, search_method, {"q": secret, "limit": 10, "ignoreDate": True})
            self.assertTrue(found.get("result"), found)

            self.assertEqual(self._rpc(proc, clear_method).get("result"), {"ok": True})
            self.assertEqual(self._rpc(proc, docs_method)["result"]["docs"], 0)
            self.assertEqual(self._rpc(proc, search_method, {"q": secret, "limit": 10, "ignoreDate": True}).get("result"), [])
        finally:
            self._stop_process(proc)
        self.assertFalse(self._secret_in_files(db_path, secret), "cleared text is still in the database files")
        self.assertEqual(self._docs_after_restart(docs_method), 0)

    def test_clear_deletes_the_files_while_the_reader_has_them_open(self):
        """On Windows an open connection stops a file from being deleted; clear must not leave the reader's open."""
        self._check_clear_deletes_the_files_while_the_reader_has_them_open("email")

    def test_memory_clear_deletes_the_files_while_the_reader_has_them_open(self):
        self._check_clear_deletes_the_files_while_the_reader_has_them_open("memory")

    def _check_clear_that_cannot_delete_answers_an_error_and_keeps_serving(self, kind):
        if os.name == "nt":
            self.skipTest("a read-only folder stands in for an undeletable file on macOS and Linux")
        index_method, clear_method, path_key, docs_method, search_method = self.CLEAR_CASES[kind]
        secret = "quarterly dentist reminder zebra"
        rows = self._clear_rows(kind, secret)
        proc = self._start_process()
        folder = None
        try:
            self.assertIn("result", self._rpc(proc, "hello", {"addonVersion": "1.3.0"}))
            db_path = Path(self._rpc(proc, "init", {"profilePath": self.temp_dir})["result"][path_key])
            folder = db_path.parent
            self.assertEqual(self._rpc(proc, index_method, {"rows": rows})["result"]["count"], len(rows))

            os.chmod(folder, 0o500)
            failed = self._rpc(proc, clear_method)
            self.assertIn("error", failed, f"a clear that deleted nothing answered {failed}")
            self.assertEqual(self._rpc(proc, docs_method)["result"]["docs"], len(rows))
            kept = self._rpc(proc, search_method, {"q": secret, "limit": 10, "ignoreDate": True})
            self.assertTrue(kept.get("result"), kept)
            # Writes still go on after it (the folder is still read-only; the files are not).
            later_secret = "lighthouse ferry quokka"
            later = self._clear_rows(kind, later_secret, prefix="later", filler=False)
            self.assertEqual(self._rpc(proc, index_method, {"rows": later})["result"]["count"], len(later))
            self.assertEqual(self._rpc(proc, docs_method)["result"]["docs"], len(rows) + len(later))
            if kind == "memory":
                written = self._rpc(proc, search_method, {"q": later_secret, "limit": 10, "ignoreDate": True}).get("result")
            else:
                # Read back by id: the hybrid ranking can leave a few fresh rows out of a search.
                written = self._rpc(proc, "getMessageByMsgId", {"msgId": later[0]["msgId"]}).get("result")
            self.assertIn(later_secret, json.dumps(written))

            os.chmod(folder, 0o700)
            self.assertEqual(self._rpc(proc, clear_method).get("result"), {"ok": True})
            self.assertEqual(self._rpc(proc, docs_method)["result"]["docs"], 0)
        finally:
            if folder is not None:
                os.chmod(folder, 0o700)
            self._stop_process(proc)
        self.assertFalse(self._secret_in_files(db_path, secret), "cleared text is still in the database files")
        self.assertEqual(self._docs_after_restart(docs_method), 0)

    def test_clear_that_cannot_delete_answers_an_error_and_keeps_serving(self):
        self._check_clear_that_cannot_delete_answers_an_error_and_keeps_serving("email")

    def test_memory_clear_that_cannot_delete_answers_an_error_and_keeps_serving(self):
        self._check_clear_that_cannot_delete_answers_an_error_and_keeps_serving("memory")

    def _check_clear_that_cannot_reopen_recovers_once_it_can(self, kind):
        """A clear that can neither delete nor open the files again answers an error, and so does a
        write while they still can't be opened; once they can be, the next requests are served from
        the database again, with no other clear and no restart: every row kept, and the write sent
        again stored and read back, its rows in a year the database had none for included."""
        if os.name == "nt":
            self.skipTest("a read-only folder and an unreadable file stand in for the fault on macOS and Linux")
        index_method, clear_method, path_key, docs_method, search_method = self.CLEAR_CASES[kind]
        secret = "quarterly dentist reminder zebra"
        rows = self._clear_rows(kind, secret)
        proc = self._start_process()
        folder = db_path = None
        try:
            self.assertIn("result", self._rpc(proc, "hello", {"addonVersion": "1.3.0"}))
            db_path = Path(self._rpc(proc, "init", {"profilePath": self.temp_dir})["result"][path_key])
            folder = db_path.parent
            self.assertEqual(self._rpc(proc, index_method, {"rows": rows})["result"]["count"], len(rows))

            os.chmod(folder, 0o500)
            os.chmod(db_path, 0o000)
            failed = self._rpc(proc, clear_method)
            self.assertIn("error", failed, f"a clear that could not reopen answered {failed}")
            # The fault is at the open: while the file cannot be opened, neither can a read or a write.
            self.assertIn("error", self._rpc(proc, docs_method))
            later_secret = "lighthouse ferry quokka"
            later = self._clear_rows(kind, later_secret, prefix="later", filler=False)
            if kind == "email":
                # Dated in a year the database has no rows for (twenty years back from now).
                later[0]["dateMs"] -= 20 * 366 * 24 * 3600 * 1000
            self.assertIn("error", self._rpc(proc, index_method, {"rows": later}))

            os.chmod(db_path, 0o600)
            os.chmod(folder, 0o700)
            # The same write first, then reads: each thread opens the database again at its next
            # request.
            self.assertEqual(self._rpc(proc, index_method, {"rows": later}).get("result", {}).get("count"), len(later))
            self.assertEqual(self._rpc(proc, docs_method).get("result", {}).get("docs"), len(rows) + len(later))
            kept = self._rpc(proc, search_method, {"q": secret, "limit": 10, "ignoreDate": True}).get("result")
            # The email search marks the matched words, so its rows are known by id.
            self.assertIn(secret if kind == "memory" else rows[0]["msgId"], json.dumps(kept))
            if kind == "memory":
                written = self._rpc(proc, search_method, {"q": later_secret, "limit": 10, "ignoreDate": True}).get("result")
            else:
                # Read back by id: the hybrid ranking can leave a few fresh rows out of a search.
                written = self._rpc(proc, "getMessageByMsgId", {"msgId": later[0]["msgId"]}).get("result")
            self.assertIn(later_secret, json.dumps(written))
        finally:
            if db_path is not None and db_path.exists():
                os.chmod(db_path, 0o600)
            if folder is not None:
                os.chmod(folder, 0o700)
            self._stop_process(proc)
        self.assertEqual(self._docs_after_restart(docs_method), len(rows) + len(later))

    def test_clear_that_cannot_reopen_recovers_once_it_can(self):
        self._check_clear_that_cannot_reopen_recovers_once_it_can("email")

    def test_memory_clear_that_cannot_reopen_recovers_once_it_can(self):
        self._check_clear_that_cannot_reopen_recovers_once_it_can("memory")

    def test_reads_sent_around_a_clear_never_fail(self):
        """Reads pipelined before and after clear / memoryClear each answer once, never an error, with
        either the state before the clear or the cleared one; both clears answer ok."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            now = int(time.time() * 1000)
            year_ms = 366 * 24 * 3600 * 1000
            for r in range(5):
                rows = [
                    {"msgId": f"r{r}-{y}-{i}", "folderId": "account:/ClearTest", "subject": f"Subject {i}",
                     "from_": "sender@example.com", "to_": "team@example.com", "body": f"walrus {i}",
                     "dateMs": now - y * year_ms, "hasAttachments": False}
                    for y in range(1, 9) for i in range(20)
                ]
                _send_message(proc, {"id": f"i{r}", "method": "indexBatch", "params": {"rows": rows}})
                self.assertIn("result", _read_message(proc))
                mem = [{"memId": f"r{r}-m{i}", "role": "user", "content": f"zebra {i}", "sessionId": "s",
                        "dateMs": now - i, "turnIndex": i} for i in range(50)]
                _send_message(proc, {"id": f"m{r}", "method": "memoryIndexBatch", "params": {"rows": mem}})
                self.assertIn("result", _read_message(proc))

                # This round's rows, and the reads' answers to them, before the clear.
                states = {"stats": (len(rows), 0), "memoryStats": (len(mem), 0)}
                reads = [("stats", None), ("search", {"q": "walrus 3", "limit": 5, "ignoreDate": True}),
                         ("memoryStats", None), ("memorySearch", {"q": "zebra"})]
                for m, prm in reads:
                    result = self._rpc(proc, m, prm)["result"]
                    if m in states:
                        self.assertEqual(result["docs"], states[m][0], m)
                    else:
                        self.assertTrue(result, f"{m} found none of this round's rows")

                sent = {}
                def send(method, params=None):
                    message_id = f"r{r}-{len(sent)}"
                    sent[message_id] = method
                    _send_message(proc, {"id": message_id, "method": method, "params": params or {}})
                for _ in range(5):
                    for m, prm in reads:
                        send(m, prm)
                send("clear")
                send("memoryClear")
                for _ in range(100):
                    for m, prm in reads:
                        send(m, prm)
                answered = []
                for _ in sent:
                    resp = _read_message(proc)
                    answered.append(resp.get("id"))
                    method = sent.get(resp.get("id"))
                    self.assertNotIn("error", resp, method)
                    result = resp["result"]
                    if method in ("clear", "memoryClear"):
                        self.assertEqual(result, {"ok": True})
                    elif method in states:
                        self.assertIn(result["docs"], states[method], method)
                    else:
                        key = "uniqueId" if method == "search" else "memId"
                        self.assertTrue(all(hit[key].startswith(f"r{r}-") for hit in result), f"{method} answered {result}")
                self.assertEqual(sorted(answered), sorted(sent))
                # Cleared.
                for m in states:
                    self.assertEqual(self._rpc(proc, m)["result"]["docs"], 0, m)
        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 6: Unknown method returns error
    # ------------------------------------------------------------------
    def test_an_exit_while_writes_are_queued_leaves_no_log_files(self):
        """Thunderbird closing the port (quit, add-on update) while indexing: the helper answers what
        it was sent and exits, and its last close of each database removes that database's -wal and
        -shm, as before the reader's connections were shared for a clear. A read-only connection
        closing last can't checkpoint, so it leaves both logs behind."""
        now = int(time.time() * 1000)
        day = 86_400_000
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            self.assertIn("result", self._rpc(proc, "indexBatch", {"rows": _filler_rows("exit")}))
            memory = [{"memId": f"exit-turn-{i}", "role": "user", "content": f"Exit question {i}", "sessionId": "exit-session",
                       "dateMs": now - i * day, "turnIndex": i} for i in range(10)]
            self.assertIn("result", self._rpc(proc, "memoryIndexBatch", {"rows": memory}))
            self.assertIn("result", self._rpc(proc, "search", {"q": "Sandwich", "limit": 10, "ignoreDate": True}))

            # Enough writes that the writer is still busy when stdin closes.
            queued = []
            for batch in range(5):
                rows = [{"msgId": f"exit-queued-{batch}-{i}", "subject": f"Queued {batch} {i}", "from_": "sender@example.com",
                         "to_": "team@example.com", "body": "Queued message text " * 20, "dateMs": now - i * day,
                         "hasAttachments": False} for i in range(200)]
                queued.append(f"exit-queued-{batch}")
                _send_message(proc, {"id": queued[-1], "method": "indexBatch", "params": {"rows": rows}})
            proc.stdin.close()

            answered = []
            while True:
                try:
                    answered.append(_read_message(proc))
                except EOFError:
                    break
            self.assertEqual(proc.wait(timeout=wait_s(120)), 0)
        finally:
            self._stop_process(proc)
        self.assertEqual(sorted(reply["id"] for reply in answered), queued)
        self.assertTrue(all("result" in reply for reply in answered), answered)
        folder = Path(self.temp_dir) / "tabmail_fts"
        self.assertTrue((folder / "fts.db").exists() and (folder / "memory.db").exists())
        self.assertEqual(sorted(f.name for f in folder.iterdir() if f.name.endswith(("-wal", "-shm"))), [])

    def test_unknown_method_returns_error(self):
        """Unknown methods return an error response (main thread handles this)."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)

            _send_message(proc, {"id": "u1", "method": "nonExistentMethod", "params": {}})
            resp = _read_message(proc)
            self.assertEqual(resp["id"], "u1")
            self.assertIn("error", resp)
            self.assertIn("Unknown", resp["error"])

        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 7: Pre-init rejects non-lifecycle methods
    # ------------------------------------------------------------------
    def test_pre_init_rejects_post_init_methods(self):
        """Before init, sending search/indexBatch etc. returns error."""
        proc = self._start_process()
        try:
            # hello first
            _send_message(proc, {"id": "p1", "method": "hello", "params": {"addonVersion": "1.3.0"}})
            resp = _read_message(proc)
            self.assertIn("result", resp)

            # Try search before init
            _send_message(proc, {"id": "p2", "method": "search", "params": {"q": "test"}})
            resp = _read_message(proc)
            self.assertEqual(resp["id"], "p2")
            self.assertIn("error", resp)
            self.assertIn("init", resp["error"].lower())

        finally:
            self._stop_process(proc)

    # ------------------------------------------------------------------
    # Test 8: Response IDs always match request IDs
    # ------------------------------------------------------------------
    def test_response_ids_match_request_ids(self):
        """Every response carries the same id as its request, across both threads."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)

            # Send requests to both threads with distinctive IDs
            ts = str(int(time.time() * 1000))
            # Reader
            _send_message(proc, {"id": "alpha", "method": "stats", "params": {}})
            # Writer
            _send_message(proc, {"id": "beta", "method": "indexBatch", "params": {"rows": [
                {"msgId": f"id-test-{ts}", "subject": "test", "from_": "a@b.com",
                 "to_": "c@d.com", "body": "test", "dateMs": 1700000000000, "hasAttachments": False}
            ]}})
            # Reader
            _send_message(proc, {"id": "gamma", "method": "stats", "params": {}})

            responses = _read_all_responses(proc, expected_count=3, timeout_seconds=wait_s(15))

            self.assertIn("alpha", responses)
            self.assertIn("beta", responses)
            self.assertIn("gamma", responses)

            for rid, resp in responses.items():
                self.assertEqual(resp["id"], rid)
                # All should succeed (no "error" key with absent "result")
                self.assertTrue("result" in resp or "error" not in resp,
                                f"Response {rid} has error: {resp.get('error')}")

        finally:
            self._stop_process(proc)

    def test_exact_folder_membership_workflow(self):
        """Fresh writes, legacy adoption, exact reads, and conflicts share one protocol contract."""
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            timestamp = str(int(time.time() * 1000))
            fresh_id = f"membership-fresh-{timestamp}"
            legacy_id = f"membership-legacy-{timestamp}"

            rows = [
                {
                    "msgId": fresh_id,
                    "folderId": "account:/Client:Acme",
                    "subject": "fresh membership",
                    "from_": "sender@test.com",
                    "to_": "recipient@test.com",
                    "body": "body",
                    "dateMs": 1700000000000,
                    "hasAttachments": False,
                },
                {
                    "msgId": legacy_id,
                    "subject": "legacy membership",
                    "from_": "sender@test.com",
                    "to_": "recipient@test.com",
                    "body": "body",
                    "dateMs": 1700000000000,
                    "hasAttachments": False,
                },
            ]
            _send_message(proc, {"id": "fm-index", "method": "indexBatch", "params": {"rows": rows}})
            response = _read_message(proc)
            self.assertEqual(response["result"]["count"], 2)

            _send_message(proc, {
                "id": "fm-fresh-list",
                "method": "listFolderMembership",
                "params": {"folderId": "account:/Client:Acme", "limit": 10},
            })
            response = _read_message(proc)
            self.assertEqual(response["result"]["msgIds"], [fresh_id])

            _send_message(proc, {
                "id": "fm-state",
                "method": "listFolderMembershipState",
                "params": {"limit": 10},
            })
            response = _read_message(proc)
            self.assertEqual(response["result"]["entries"], [
                {"msgId": fresh_id, "folderId": "account:/Client:Acme"},
                {"msgId": legacy_id, "folderId": None},
            ])

            _send_message(proc, {
                "id": "fm-assign",
                "method": "assignFolderMembershipBatch",
                "params": {"assignments": [{"msgId": legacy_id, "folderId": "account:/Archive"}]},
            })
            response = _read_message(proc)
            self.assertEqual(response["result"]["assigned"], 1)
            self.assertEqual(response["result"]["alreadyAssigned"], 0)
            self.assertEqual(response["result"]["missing"], 0)

            _send_message(proc, {
                "id": "fm-list",
                "method": "listFolderMembership",
                "params": {"folderId": "account:/Archive", "limit": 10},
            })
            response = _read_message(proc)
            self.assertEqual(response["result"]["msgIds"], [legacy_id])
            self.assertTrue(response["result"]["done"])

            _send_message(proc, {
                "id": "fm-conflict",
                "method": "indexBatch",
                "params": {"rows": [{"msgId": legacy_id, "folderId": "account:/Other"}]},
            })
            response = _read_message(proc)
            self.assertIn("error", response)
            self.assertIn("conflicting folderId", response["error"])
        finally:
            self._stop_process(proc)

    def test_existing_sharded_database_adds_empty_membership_relation(self):
        """An old nonempty database gets constant-size relation DDL without a content refeed."""
        legacy_id = f"membership-upgrade-{int(time.time() * 1000)}"
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            _send_message(proc, {
                "id": "upgrade-index",
                "method": "indexBatch",
                "params": {"rows": [{
                    "msgId": legacy_id,
                    "subject": "legacy row",
                    "from_": "sender@test.com",
                    "to_": "recipient@test.com",
                    "body": "body",
                    "dateMs": 1700000000000,
                    "hasAttachments": False,
                }]},
            })
            response = _read_message(proc)
            self.assertEqual(response["result"]["count"], 1)
        finally:
            self._stop_process(proc)

        db_path = Path(self.temp_dir) / "tabmail_fts" / "fts.db"
        with sqlite3.connect(db_path) as connection:
            connection.execute("DROP TABLE message_folder_membership")

        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            _send_message(proc, {
                "id": "upgrade-state",
                "method": "listFolderMembershipState",
                "params": {"limit": 10},
            })
            response = _read_message(proc)
            self.assertEqual(response["result"]["entries"], [
                {"msgId": legacy_id, "folderId": None},
            ])

            _send_message(proc, {"id": "upgrade-stats", "method": "stats", "params": {}})
            response = _read_message(proc)
            self.assertEqual(response["result"]["docs"], 1)
        finally:
            self._stop_process(proc)

    def test_writer_converts_a_shard_without_attachment_names_after_init(self):
        """Init answers at once; the idle writer then adds the attachmentNames column in place."""
        legacy_id = f"names-upgrade-{int(time.time() * 1000)}"
        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            _send_message(proc, {
                "id": "names-index-old",
                "method": "indexBatch",
                "params": {"rows": [{
                    "msgId": legacy_id,
                    "subject": "legacy statement",
                    "from_": "sender@test.com",
                    "body": "body",
                    "dateMs": 1550000000000,
                }]},
            })
            self.assertEqual(_read_message(proc)["result"]["count"], 1)
        finally:
            self._stop_process(proc)

        # Recreate the shard in the schema every install had before the column.
        db_path = Path(self.temp_dir) / "tabmail_fts" / "fts.db"
        columns = "msgId, subject, from_, to_, cc, bcc, body"
        with sqlite3.connect(db_path) as connection:
            create_sql = connection.execute(
                "SELECT sql FROM sqlite_master WHERE name = 'messages_fts_2019'"
            ).fetchone()[0]
            tokenize = create_sql.split('tokenize = "')[1].split('"')[0]
            connection.execute(
                f"CREATE VIRTUAL TABLE legacy USING fts5({columns}, tokenize = \"{tokenize}\", prefix = '2 3 4')"
            )
            connection.execute(f"INSERT INTO legacy(rowid, {columns}) SELECT rowid, {columns} FROM messages_fts_2019")
            connection.execute("DROP TABLE messages_fts_2019")
            connection.execute("ALTER TABLE legacy RENAME TO messages_fts_2019")

        def shard_columns():
            with sqlite3.connect(db_path) as connection:
                return [row[1] for row in connection.execute("PRAGMA table_info(messages_fts_2019)")]

        self.assertNotIn("attachmentNames", shard_columns())

        proc = self._start_process()
        try:
            self._hello_and_init(proc)
            deadline = time.time() + wait_s(30)
            while "attachmentNames" not in shard_columns():
                self.assertLess(time.time(), deadline, "idle writer never converted the shard")
                time.sleep(0.1)

            _send_message(proc, {
                "id": "names-index-new",
                "method": "indexBatch",
                "params": {"rows": [{
                    "msgId": f"{legacy_id}-new",
                    "subject": "new mail",
                    "from_": "sender@test.com",
                    "body": "body",
                    "dateMs": 1550000000000,
                    "attachmentNames": "Quarterly-Statement.pdf",
                }] + [{
                    # Unrelated mail, so the search term is rare enough to score.
                    "msgId": f"{legacy_id}-other{i}",
                    "subject": "lunch plans",
                    "from_": "friend@test.com",
                    "body": "see you at noon",
                    "dateMs": 1550000000000,
                } for i in range(8)]},
            })
            self.assertEqual(_read_message(proc)["result"]["count"], 9)

            _send_message(proc, {"id": "names-search", "method": "search", "params": {"q": "statement", "ignoreDate": True}})
            response = _read_message(proc)
            hits = sorted(hit["uniqueId"] for hit in response["result"])
            self.assertEqual(hits, [legacy_id, f"{legacy_id}-new"])
        finally:
            self._stop_process(proc)


if __name__ == "__main__":
    unittest.main(verbosity=2)
