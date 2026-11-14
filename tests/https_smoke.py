#!/usr/bin/env python3
"""Real TLS/pairing smoke check, standard library only; no sibling imports."""
import hashlib
import json
import pathlib
import signal
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

binary = str(pathlib.Path(sys.argv[1]).resolve())
with tempfile.TemporaryDirectory(prefix="companion-tls-") as tmp:
    root = pathlib.Path(tmp)
    # Ask the OS for a free loopback port; retrying handles the small release/bind gap.
    import socket
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = {"bind": f"127.0.0.1:{port}", "data_dir": str(root / "data"),
              "clients": [], "modules": [], "pairing_token": "synthetic-one-time-token-123456",
              "pairing_book_ids": ["synthetic-book"]}
    path = root / "config.json"
    path.write_text(json.dumps(config))
    with (root / "stderr.log").open("w+") as stderr:
        child = subprocess.Popen([binary, "serve", "--config", str(path)], stderr=stderr)
        try:
            deadline = time.monotonic() + 15
            while True:
                if child.poll() is not None:
                    raise AssertionError("server exited before TLS startup")
                try:
                    context = ssl.create_default_context(cafile=str(root / "data/dev-cert.pem"))
                    request = urllib.request.Request(f"https://localhost:{port}/v1/capabilities")
                    urllib.request.urlopen(request, context=context, timeout=1)
                except urllib.error.HTTPError as error:
                    assert error.code == 401
                    break
                except (OSError, ValueError):
                    assert time.monotonic() < deadline, "TLS startup timed out"
                    time.sleep(0.05)
            def call(endpoint, body=None, token=None):
                headers = {"Content-Type": "application/json"}
                if token:
                    headers["Authorization"] = "Bearer " + token
                req = urllib.request.Request(f"https://localhost:{port}" + endpoint,
                    data=None if body is None else json.dumps(body).encode(), headers=headers)
                with urllib.request.urlopen(req, context=context, timeout=3) as response:
                    return json.load(response)
            pair = {"pairing_token": config["pairing_token"], "client_id": "synthetic-phone"}
            result = call("/v1/pair", pair)
            assert result["book_ids"] == ["synthetic-book"]
            assert call("/v1/capabilities", token=result["token"])["protocol_version"] == "1.0.0"
            try:
                call("/v1/pair", pair)
                raise AssertionError("one-time pairing reused")
            except urllib.error.HTTPError as error:
                assert error.code == 409
            pem = (root / "data/dev-cert.pem").read_text()
            fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
            stderr.flush()
            assert fingerprint in (root / "stderr.log").read_text()
            child.send_signal(signal.SIGINT)
            assert child.wait(timeout=5) == 0
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    config["bind"] = "0.0.0.0:9443"
    path.write_text(json.dumps(config))
    rejected = subprocess.run([binary, "serve", "--config", str(path), "--http-loopback"],
                              capture_output=True, timeout=5)
    assert rejected.returncode != 0
    assert b"restricted to explicit loopback" in rejected.stderr
print("TLS, certificate fingerprint, bearer guard, one-time pairing, and HTTP boundary passed")
