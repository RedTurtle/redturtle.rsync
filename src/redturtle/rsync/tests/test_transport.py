# -*- coding: utf-8 -*-
"""Test del trasporto delle sorgenti: nessuna connessione di rete reale."""

from redturtle.rsync import transport
from unittest import mock
from urllib.parse import urlparse

import ftplib
import os
import shutil
import ssl
import tempfile
import unittest

PREFIX = "TEST_SOURCE"
LOCAL_ENV = "TEST_LOCAL_SOURCE_DIR"


def _clean_env():
    for name in list(os.environ):
        if name.startswith(PREFIX) or name == LOCAL_ENV:
            del os.environ[name]


class EnvTestCase(unittest.TestCase):
    def setUp(self):
        self._environ = dict(os.environ)
        _clean_env()

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._environ)


class TestCredentials(EnvTestCase):
    def test_uri_wins_over_env_and_netrc(self):
        os.environ[f"{PREFIX}_USERNAME"] = "env-user"
        parsed = urlparse("ftps://user%40dom:p%40ss@example.org/dir/file.csv")
        self.assertEqual(
            transport._credentials(parsed, env_prefix=PREFIX), ("user@dom", "p@ss")
        )

    def test_env_wins_over_netrc(self):
        os.environ[f"{PREFIX}_USERNAME"] = "env-user"
        os.environ[f"{PREFIX}_PASSWORD"] = "env-pass"
        with mock.patch.object(transport.netrc, "netrc") as netrc_factory:
            credentials = transport._credentials(
                urlparse("ftps://example.org/dir/"), env_prefix=PREFIX
            )
        self.assertEqual(credentials, ("env-user", "env-pass"))
        netrc_factory.assert_not_called()

    def test_netrc_fallback(self):
        fake = mock.Mock()
        fake.authenticators.return_value = ("netrc-user", None, "netrc-pass")
        with mock.patch.object(transport.netrc, "netrc", return_value=fake):
            credentials = transport._credentials(
                urlparse("ftps://example.org/dir/"), env_prefix=PREFIX
            )
        self.assertEqual(credentials, ("netrc-user", "netrc-pass"))
        fake.authenticators.assert_called_once_with("example.org")

    def test_no_credentials(self):
        fake = mock.Mock()
        fake.authenticators.return_value = None
        with mock.patch.object(transport.netrc, "netrc", return_value=fake):
            with self.assertRaisesRegex(RuntimeError, f"{PREFIX}_USERNAME"):
                transport._credentials(
                    urlparse("ftps://example.org/dir/"), env_prefix=PREFIX
                )


class TestRedact(unittest.TestCase):
    def test_password_is_hidden(self):
        self.assertEqual(
            transport.redact_uri("ftps://user:secret@host:2121/export/"),
            "ftps://user:***@host:2121/export/",
        )

    def test_uri_without_password_is_unchanged(self):
        uri = "ftps://host:2121/export/"
        self.assertEqual(transport.redact_uri(uri), uri)

    def test_split_remote_path_rejects_directory(self):
        with self.assertRaises(ValueError):
            transport._split_remote_path(urlparse("ftps://user:secret@host/dir/"))


class TestLocalFiles(EnvTestCase):
    def setUp(self):
        super().setUp()
        self.root = tempfile.mkdtemp()
        self.source = os.path.join(self.root, "source")
        os.makedirs(self.source)
        for name, payload in (("a.csv", b"A"), ("b.csv", b"B")):
            with open(os.path.join(self.source, name), "wb") as handle:
                handle.write(payload)

    def tearDown(self):
        shutil.rmtree(self.root)
        super().tearDown()

    def test_local_disabled_without_env(self):
        with self.assertRaisesRegex(ValueError, LOCAL_ENV):
            transport.fetch_files(self.source, ["a.csv"], local_dir_env=LOCAL_ENV)

    def test_local_disabled_without_env_name(self):
        os.environ[LOCAL_ENV] = self.root
        with self.assertRaises(ValueError):
            transport.fetch_bytes(os.path.join(self.source, "a.csv"))

    def test_local_outside_allowed_dir(self):
        os.environ[LOCAL_ENV] = self.source
        with self.assertRaisesRegex(ValueError, "fuori dalla directory"):
            transport.fetch_bytes(
                os.path.join(self.source, "..", "x"), local_dir_env=LOCAL_ENV
            )

    def test_fetch_bytes_and_text(self):
        os.environ[LOCAL_ENV] = self.root
        path = os.path.join(self.source, "a.csv")
        self.assertEqual(transport.fetch_bytes(path, local_dir_env=LOCAL_ENV), b"A")
        self.assertEqual(
            transport.fetch_text("file://" + path, local_dir_env=LOCAL_ENV), "A"
        )

    def test_fetch_files(self):
        os.environ[LOCAL_ENV] = self.root
        result = transport.fetch_files(
            self.source + "/",
            {"a.csv": True, "b.csv": True, "c.csv": False},
            local_dir_env=LOCAL_ENV,
        )
        self.assertEqual(result, {"a.csv": b"A", "b.csv": b"B", "c.csv": None})

    def test_fetch_files_missing_required(self):
        os.environ[LOCAL_ENV] = self.root
        with self.assertRaisesRegex(FileNotFoundError, "c.csv, d.csv"):
            transport.fetch_files(
                self.source, ["a.csv", "c.csv", "d.csv"], local_dir_env=LOCAL_ENV
            )

    def test_invalid_file_name(self):
        os.environ[LOCAL_ENV] = self.root
        with self.assertRaises(ValueError):
            transport.fetch_files(self.source, ["../a.csv"], local_dir_env=LOCAL_ENV)


class FakeFTP:
    """Sostituto di ReusedSessionFTP_TLS: registra le chiamate."""

    files = {}
    instances = []

    def __init__(self, context=None, timeout=None):
        self.context = context
        self.calls = []
        FakeFTP.instances.append(self)

    def connect(self, host, port):
        self.calls.append(("connect", host, port))

    def login(self, user, password):
        self.calls.append(("login", user, password))

    def prot_p(self):
        self.calls.append(("prot_p",))

    def cwd(self, directory):
        self.calls.append(("cwd", directory))

    def retrbinary(self, cmd, callback):
        name = cmd.split(" ", 1)[1]
        if name not in self.files:
            raise ftplib.error_perm(f"550 {name}: No such file or directory")
        callback(self.files[name])

    def close(self):
        self.calls.append(("close",))


class TestFTPS(EnvTestCase):
    def setUp(self):
        super().setUp()
        FakeFTP.instances = []
        FakeFTP.files = {"Base.csv": b"BASE", "AT.csv": b"AT"}
        os.environ[f"{PREFIX}_USERNAME"] = "redturtle"
        os.environ[f"{PREFIX}_PASSWORD"] = "secret"
        patcher = mock.patch.object(transport, "ReusedSessionFTP_TLS", FakeFTP)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_fetch_files_single_connection(self):
        result = transport.fetch_files(
            "ftps://ftps.example.org:2121/export/",
            {"Base.csv": True, "AT.csv": True, "NCP.csv": False},
            env_prefix=PREFIX,
        )
        self.assertEqual(
            result, {"Base.csv": b"BASE", "AT.csv": b"AT", "NCP.csv": None}
        )
        self.assertEqual(len(FakeFTP.instances), 1)
        calls = FakeFTP.instances[0].calls
        self.assertEqual(calls[0], ("connect", "ftps.example.org", 2121))
        self.assertEqual(calls[1], ("login", "redturtle", "secret"))
        self.assertIn(("prot_p",), calls)
        self.assertIn(("cwd", "export"), calls)
        self.assertEqual(calls[-1], ("close",))

    def test_fetch_files_missing_required(self):
        with self.assertRaisesRegex(FileNotFoundError, "NCP.csv"):
            transport.fetch_files(
                "ftps://user:pw@ftps.example.org/export", ["Base.csv", "NCP.csv"]
            )
        self.assertEqual(FakeFTP.instances[0].calls[-1], ("close",))

    def test_other_ftp_errors_are_raised(self):
        def denied(cmd, callback):
            raise ftplib.error_perm("530 Not logged in")

        with mock.patch.object(FakeFTP, "retrbinary", side_effect=denied):
            with self.assertRaises(ftplib.error_perm):
                transport.fetch_files(
                    "ftps://ftps.example.org/export/", ["Base.csv"], env_prefix=PREFIX
                )

    def test_tls_verified_by_default(self):
        transport.fetch_files(
            "ftps://ftps.example.org/export/", ["Base.csv"], env_prefix=PREFIX
        )
        context = FakeFTP.instances[0].context
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)

    def test_tls_verify_opt_out(self):
        os.environ[f"{PREFIX}_TLS_VERIFY"] = "false"
        transport.fetch_files(
            "ftps://ftps.example.org/export/", ["Base.csv"], env_prefix=PREFIX
        )
        context = FakeFTP.instances[0].context
        self.assertEqual(context.verify_mode, ssl.CERT_NONE)

    def test_cafile(self):
        os.environ[f"{PREFIX}_CAFILE"] = "/path/to/server-ca.pem"
        with mock.patch.object(transport.ssl, "create_default_context") as factory:
            transport._ftps_context(PREFIX)
        factory.assert_called_once_with(cafile="/path/to/server-ca.pem")


class TestReusedSession(unittest.TestCase):
    def test_data_channel_reuses_control_session(self):
        ftp = transport.ReusedSessionFTP_TLS.__new__(transport.ReusedSessionFTP_TLS)
        ftp._prot_p = True
        ftp.host = "ftps.example.org"
        ftp.sock = mock.Mock(session="SESSION")
        ftp.context = mock.Mock()
        raw = mock.Mock()
        with mock.patch.object(ftplib.FTP, "ntransfercmd", return_value=(raw, 10)):
            conn, size = ftp.ntransfercmd("RETR x")
        ftp.context.wrap_socket.assert_called_once_with(
            raw, server_hostname="ftps.example.org", session="SESSION"
        )
        self.assertEqual(size, 10)
        self.assertIs(conn, ftp.context.wrap_socket.return_value)
