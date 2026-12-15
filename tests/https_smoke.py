#!/usr/bin/env python3
"""Real TLS, SPKI pinning, QR invite, /healthz, /v2/* pairing/sync, and SIGTERM smoke test."""
import hashlib
import json
import pathlib
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

binary = str(pathlib.Path(sys.argv[1]).resolve())
with tempfile.TemporaryDirectory(prefix="companion-v2-tls-") as tmp:
    root = pathlib.Path(tmp)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = {
        "bind": f"127.0.0.1:{port}",
        "data_dir": str(root / "data"),
        "clients": [],
        "modules": [],
        "pairing_token": "synthetic-one-time-token-123456",
        "pairing_book_ids": ["synthetic-book"],
    }
    path = root / "config.json"
    path.write_text(json.dumps(config))
    with (root / "stderr.log").open("w+") as stderr:
        child = subprocess.Popen([binary, "serve", "--config", str(path)], stderr=stderr)
        try:
            deadline = time.monotonic() + 15
            while True:
                if child.poll() is not None:
                    stderr.flush()
                    raise AssertionError(
                        f"server exited ({child.returncode}) before TLS startup:\n{(root / 'stderr.log').read_text()}"
                    )
                try:
                    context = ssl.create_default_context(cafile=str(root / "data/dev-cert.pem"))
                    opener = urllib.request.build_opener(
                        urllib.request.ProxyHandler({}),
                        urllib.request.HTTPSHandler(context=context),
                    )
                    req = urllib.request.Request(f"https://localhost:{port}/healthz")
                    with opener.open(req, timeout=1) as resp:
                        health = json.load(resp)
                        assert health["status"] == "ok"
                        assert health["protocol_version"] == "2.1.0"
                        assert health["sync_enabled"] is False
                    break
                except (OSError, ValueError, urllib.error.URLError):
                    assert time.monotonic() < deadline, "TLS startup timed out"
                    time.sleep(0.05)

            def call(endpoint, body=None, token=None, method=None):
                headers = {"Content-Type": "application/json"}
                if token:
                    headers["Authorization"] = "Bearer " + token
                req = urllib.request.Request(
                    f"https://localhost:{port}{endpoint}",
                    data=None if body is None else json.dumps(body).encode(),
                    headers=headers,
                    method=method,
                )
                with opener.open(req, timeout=3) as response:
                    return json.load(response)

            # Unauthenticated /v2/capabilities rejected with 401
            try:
                call("/v2/capabilities")
                raise AssertionError("unauthenticated capabilities allowed")
            except urllib.error.HTTPError as err:
                assert err.code == 401

            # One-time pairing
            pair = {"pairing_token": config["pairing_token"], "client_id": "synthetic-phone"}
            result = call("/v2/pair", pair)
            assert result["book_ids"] == ["synthetic-book"]
            caps = call("/v2/capabilities", token=result["token"])
            assert caps["protocol_version"] == "2.1.0"
            assert "sse_events" in caps["features"]
            assert "blind_e2ee_sync" not in caps["features"]

            # Sync disabled by default -> 404 sync_disabled
            try:
                call("/v2/sync/vault-1/deltas", token=result["token"])
                raise AssertionError("sync should be disabled by default")
            except urllib.error.HTTPError as err:
                assert err.code == 404

            # One-time pairing cannot be reused
            try:
                call("/v2/pair", pair)
                raise AssertionError("one-time pairing reused")
            except urllib.error.HTTPError as err:
                assert err.code == 409

            # Invite with --endpoint and --qr emits pair_uri, spki_sha256, and qr_ascii
            invite_proc = subprocess.run(
                [
                    binary,
                    "invite",
                    "--config",
                    str(path),
                    "--client",
                    "invited-phone",
                    "--endpoint",
                    f"https://localhost:{port}",
                    "--qr",
                ],
                capture_output=True,
                check=True,
                timeout=10,
            )
            invite = json.loads(invite_proc.stdout)
            pem = (root / "data/dev-cert.pem").read_text()
            fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
            assert invite["certificate_sha256"] == fingerprint
            assert len(invite["spki_sha256"]) == 64
            assert invite["pair_uri"].startswith("whisperbook://pair?url=")
            assert f"spki={invite['spki_sha256']}" in invite["pair_uri"]
            assert "\u2588" in invite["qr_ascii"] or "\u2580" in invite["qr_ascii"]

            paired = call(
                "/v2/pair",
                {"pairing_token": invite["pairing_token"], "client_id": "invited-phone"},
            )
            assert paired["book_ids"] == []
            assert "invites" in call("/v2/capabilities", token=paired["token"])["features"]

            # Invite cannot be reused
            try:
                call(
                    "/v2/pair",
                    {"pairing_token": invite["pairing_token"], "client_id": "invited-phone"},
                )
                raise AssertionError("invite reused")
            except urllib.error.HTTPError as err:
                assert err.code == 403

            def refused(token):
                try:
                    call("/v2/capabilities", token=token)
                    raise AssertionError("replaced or revoked token still works")
                except urllib.error.HTTPError as err:
                    assert err.code == 401

            # Token rotation via re-invite
            again = json.loads(
                subprocess.run(
                    [binary, "invite", "--config", str(path), "--client", "invited-phone"],
                    capture_output=True,
                    check=True,
                    timeout=10,
                ).stdout
            )
            repaired = call(
                "/v2/pair",
                {"pairing_token": again["pairing_token"], "client_id": "invited-phone"},
            )
            assert repaired["client_id"] == "invited-phone" and repaired["token"] != paired["token"]
            assert call("/v2/capabilities", token=repaired["token"])["protocol_version"] == "2.1.0"
            refused(paired["token"])

            # Revocation drops token cleanly
            for dropped in (True, False):
                revoked = subprocess.run(
                    [binary, "revoke", "--config", str(path), "--client", "invited-phone"],
                    capture_output=True,
                    check=True,
                    timeout=10,
                )
                assert json.loads(revoked.stdout)["token_dropped"] is dropped
            refused(repaired["token"])

            stderr.flush()
            stderr_text = (root / "stderr.log").read_text()
            assert fingerprint in stderr_text
            assert invite["spki_sha256"] in stderr_text

            # Graceful SIGTERM shutdown exits cleanly (0)
            child.send_signal(signal.SIGTERM)
            assert child.wait(timeout=5) == 0
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()

    # Loopback HTTP refused on non-loopback bind
    config["bind"] = "0.0.0.0:9443"
    path.write_text(json.dumps(config))
    rejected = subprocess.run(
        [binary, "serve", "--config", str(path), "--http-loopback"],
        capture_output=True,
        timeout=5,
    )
    assert rejected.returncode != 0
    assert b"restricted to explicit loopback" in rejected.stderr

print("Companion v2.0.0 TLS, SPKI/QR invite, /healthz, /v2/* pairing, sync-off, SIGTERM, and HTTP boundary passed")
