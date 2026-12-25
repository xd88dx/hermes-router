"""Smoke tests: compile everything, boot the router without Telegram,
and query its localhost admin API."""
import json
import os
import py_compile
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WSS_PORT = 27611
ADMIN_PORT = 27612


class SmokeTest(unittest.TestCase):
    def test_sources_compile(self):
        for rel in ("router/router.py", "connector/connector.py",
                    "plugins/task-resume/__init__.py"):
            py_compile.compile(os.path.join(ROOT, rel), doraise=True)

    def test_router_boots_and_admin_status(self):
        work = tempfile.mkdtemp(prefix="hermes-router-test-")
        shutil.copy(os.path.join(ROOT, "router/router.py"),
                    os.path.join(work, "router.py"))
        shutil.copy(os.path.join(ROOT, "connector/connector.py"),
                    os.path.join(work, "connector-latest.py"))
        with open(os.path.join(work, "config.json"), "w") as f:
            json.dump({"owner_tg_id": 123456789, "port": WSS_PORT,
                       "admin_port": ADMIN_PORT, "farms": {}}, f)
        with open(os.path.join(work, ".env"), "w") as f:
            f.write("ADMIN_TOKEN=test-admin-token\n")  # no TG token: TG off
        proc = subprocess.Popen(
            [sys.executable, os.path.join(work, "router.py")],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            deadline = time.time() + 20
            status = None
            while time.time() < deadline:
                if proc.poll() is not None:
                    self.fail("router exited early:\n" + proc.stdout.read())
                try:
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{ADMIN_PORT}/status",
                        headers={"Authorization": "Bearer test-admin-token"})
                    with urllib.request.urlopen(req, timeout=2) as r:
                        status = json.load(r)
                    break
                except Exception:
                    time.sleep(0.3)
            self.assertIsNotNone(status, "admin API did not come up")
            self.assertFalse(status["telegram"])
            self.assertIn("farms", status)
            # WSS port accepts TCP connections (TLS handshake is the
            # connector's job, with certificate fingerprint pinning).
            with socket.create_connection(("127.0.0.1", WSS_PORT), 3):
                pass
            # Self-signed certificate was generated into data/.
            self.assertTrue(os.path.exists(os.path.join(work, "data/cert.pem")))
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            proc.stdout.close()


if __name__ == "__main__":
    unittest.main()
