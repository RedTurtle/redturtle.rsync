# -*- coding: utf-8 -*-
"""Trasporto delle sorgenti dei sync: dalla URI al contenuto dei file.

Il trasporto è tenuto separato dal parsing, così lo stesso parser gira sia in
produzione (FTPS, SFTP, HTTPS) sia in sviluppo (copia locale dei file), senza
toccare la rete nei test.

Schemi supportati:

* ``ftps://host:porta/percorso`` — FTPS esplicito (``AUTH TLS``)
* ``sftp://host/percorso`` — SFTP (richiede ``paramiko``)
* ``http(s)://...`` — download HTTP
* ``file:///percorso/locale`` o un percorso semplice — file su disco

Si può recuperare un file solo (:func:`fetch_text`, :func:`fetch_bytes`) oppure
più file della stessa directory remota con una sola connessione
(:func:`fetch_files`): in quel caso la URI indica la **directory** e i nomi dei
file li dichiara chi chiama.

Credenziali per ftps/sftp, in ordine di precedenza:

1. ``utente:password@`` nella URI;
2. le variabili d'ambiente ``<env_prefix>_USERNAME`` e ``<env_prefix>_PASSWORD``,
   pensate per essere esportate dallo script cron che lancia il sync (così non
   finiscono nella configurazione dell'istanza né nel registry);
3. il ``~/.netrc`` dell'utente di sistema, indicizzato per hostname.

Certificato FTPS: viene **sempre verificato**, con le CA di sistema oppure con
il file PEM indicato da ``<env_prefix>_CAFILE`` (per esempio il certificato
autofirmato del server, o la sua CA). Solo se il server non presenta un
certificato verificabile e non se ne dispone si può disattivare la verifica con
``<env_prefix>_TLS_VERIFY=false``: il canale resta cifrato ma non autenticato,
ed è segnalato nel log a ogni connessione.

I percorsi locali sono confinati alla directory indicata dalla variabile
d'ambiente ``local_dir_env``: la URI della sorgente è di solito configurabile
dal control panel, e senza questo vincolo un amministratore del pannello
potrebbe far leggere all'istanza un file arbitrario del filesystem. Se la
variabile non è indicata o non è impostata, i percorsi locali sono disabilitati.
"""

from urllib.parse import unquote
from urllib.parse import urljoin
from urllib.parse import urlparse
from urllib.parse import urlunparse

import ftplib
import io
import logging
import netrc
import os
import posixpath
import ssl

logger = logging.getLogger("redturtle.rsync")

DEFAULT_FTPS_PORT = 21
DEFAULT_SFTP_PORT = 22

#: Timeout, in secondi, delle connessioni FTPS e SFTP.
CONNECT_TIMEOUT = 60


def redact_uri(uri):
    """La URI senza l'eventuale password, da usare nei log e negli errori."""
    if not uri:
        return uri
    parsed = urlparse(uri)
    if not parsed.password:
        return uri
    netloc = parsed.hostname or ""
    if parsed.username:
        netloc = f"{parsed.username}:***@{netloc}"
    if parsed.port:
        netloc = f"{netloc}:{parsed.port}"
    return urlunparse(parsed._replace(netloc=netloc))


def _env(env_prefix, name):
    if not env_prefix:
        return None
    return os.environ.get(f"{env_prefix}_{name}") or None


def _credentials(parsed, env_prefix=None):
    """Credenziali per la URI: URI, poi variabili d'ambiente, poi ``.netrc``."""
    if parsed.username:
        return unquote(parsed.username), unquote(parsed.password or "")
    username = _env(env_prefix, "USERNAME")
    if username:
        return username, _env(env_prefix, "PASSWORD") or ""
    try:
        auth = netrc.netrc().authenticators(parsed.hostname)
    except (OSError, netrc.NetrcParseError) as error:
        logger.warning("Impossibile leggere ~/.netrc: %s", error)
        auth = None
    if not auth:
        hint = (
            f" né in {env_prefix}_USERNAME/{env_prefix}_PASSWORD" if env_prefix else ""
        )
        raise RuntimeError(
            f"Nessuna credenziale per {parsed.hostname}: non indicata nella URI"
            f"{hint} né in ~/.netrc."
        )
    login, _account, password = auth
    return login, password or ""


def _split_remote_path(parsed):
    """Divide il path della URI in (directory, nome file)."""
    path = unquote(parsed.path or "").lstrip("/")
    if not path or path.endswith("/"):
        raise ValueError(f"La URI {redact_uri(parsed.geturl())!r} non indica un file.")
    directory, _, filename = path.rpartition("/")
    return directory, filename


def _remote_directory(parsed):
    """La directory indicata dal path della URI, senza slash ai bordi."""
    return unquote(parsed.path or "").strip("/")


def _normalize_files(files):
    """``files`` come dict nome → obbligatorio.

    Accetta sia un dict (nome → bool) sia un elenco di nomi, tutti obbligatori.
    """
    if isinstance(files, dict):
        normalized = {name: bool(required) for name, required in files.items()}
    else:
        normalized = dict.fromkeys(files, True)
    if not normalized:
        raise ValueError("Nessun file da recuperare.")
    for name in normalized:
        if not name or "/" in name or name in (".", ".."):
            raise ValueError(f"Nome di file non valido: {name!r}.")
    return normalized


def _check_missing(base_uri, files, result):
    """Alza un errore per i file obbligatori mancanti, segnala gli opzionali."""
    missing_required = [n for n, req in files.items() if req and result.get(n) is None]
    if missing_required:
        raise FileNotFoundError(
            f"File obbligatori mancanti in {redact_uri(base_uri)}: "
            f"{', '.join(missing_required)}."
        )
    for name, required in files.items():
        if not required and result.get(name) is None:
            logger.warning(
                "File opzionale %s non presente in %s: proseguo senza.",
                name,
                redact_uri(base_uri),
            )
    return result


# --- FTPS ---------------------------------------------------------------------


class ReusedSessionFTP_TLS(ftplib.FTP_TLS):
    """``FTP_TLS`` che riusa la sessione TLS del canale di controllo sui dati.

    Molti server FTPS (vsftpd con ``require_ssl_reuse``, FileZilla Server, ...)
    rifiutano il canale dati con ``522`` se la sessione TLS non è la stessa del
    canale di controllo; ``ftplib`` non la riusa da sé.
    """

    def ntransfercmd(self, cmd, rest=None):
        conn, size = ftplib.FTP.ntransfercmd(self, cmd, rest)
        if self._prot_p:
            conn = self.context.wrap_socket(
                conn, server_hostname=self.host, session=self.sock.session
            )
        return conn, size


#: Valori di ``<env_prefix>_TLS_VERIFY`` che disattivano la verifica.
TLS_VERIFY_OFF = ("0", "false", "no", "off")


def _ftps_context(env_prefix):
    """Contesto TLS per FTPS: verifica il certificato salvo opt-out esplicito."""
    verify = (_env(env_prefix, "TLS_VERIFY") or "true").strip().lower()
    if verify not in TLS_VERIFY_OFF:
        return ssl.create_default_context(cafile=_env(env_prefix, "CAFILE"))
    logger.warning(
        "Certificato FTPS NON verificato (%s_TLS_VERIFY=%s): il canale è "
        "cifrato ma non autenticato. Impostare %s_CAFILE con il certificato "
        "del server e rimuovere l'opt-out.",
        env_prefix,
        verify,
        env_prefix,
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


def _ftps_connect(parsed, env_prefix):
    login, password = _credentials(parsed, env_prefix=env_prefix)
    # FTP_TLS + prot_p: canale di controllo e dati entrambi cifrati (FTPS
    # esplicito), non FTP in chiaro.
    ftp = ReusedSessionFTP_TLS(
        context=_ftps_context(env_prefix), timeout=CONNECT_TIMEOUT
    )
    try:
        ftp.connect(host=parsed.hostname, port=parsed.port or DEFAULT_FTPS_PORT)
        ftp.login(login, password)
        ftp.prot_p()
    except Exception:
        _ftps_close(ftp)
        raise
    return ftp


def _ftps_close(ftp):
    try:
        ftp.close()
    except Exception:
        logger.warning("Errore chiudendo la connessione FTPS", exc_info=True)


def _ftps_retrieve(ftp, filename, binary):
    if binary:
        # retrbinary, non retrlines: quest'ultimo decodifica in stringa e
        # normalizza i fine riga, corrompendo qualsiasi file binario.
        buffer = io.BytesIO()
        ftp.retrbinary(f"RETR {filename}", buffer.write)
    else:
        buffer = io.StringIO()
        ftp.retrlines(f"RETR {filename}", lambda row: buffer.write(row + "\n"))
    return buffer.getvalue()


def _is_ftp_not_found(error):
    return str(error).startswith("550")


def _fetch_ftps(parsed, binary, env_prefix):
    directory, filename = _split_remote_path(parsed)
    ftp = _ftps_connect(parsed, env_prefix)
    try:
        if directory:
            ftp.cwd(directory)
        return _ftps_retrieve(ftp, filename, binary)
    finally:
        _ftps_close(ftp)


def _fetch_ftps_files(parsed, files, env_prefix):
    directory = _remote_directory(parsed)
    result = {}
    ftp = _ftps_connect(parsed, env_prefix)
    try:
        if directory:
            ftp.cwd(directory)
        for name in files:
            try:
                result[name] = _ftps_retrieve(ftp, name, binary=True)
            except ftplib.error_perm as error:
                if not _is_ftp_not_found(error):
                    raise
                result[name] = None
    finally:
        _ftps_close(ftp)
    return result


# --- SFTP ---------------------------------------------------------------------


def _sftp_client(parsed, env_prefix):
    try:
        import paramiko
    except ImportError as error:  # pragma: no cover - dipende dall'ambiente
        raise RuntimeError(
            "Il supporto SFTP richiede il pacchetto 'paramiko', non installato."
        ) from error

    login, password = _credentials(parsed, env_prefix=env_prefix)
    client = paramiko.SSHClient()
    client.load_system_host_keys()
    # Rifiuta gli host sconosciuti: accettarli in automatico esporrebbe il
    # trasferimento a un man-in-the-middle. La chiave va aggiunta a
    # ~/.ssh/known_hosts sulla macchina che esegue il sync.
    client.set_missing_host_key_policy(paramiko.RejectPolicy())
    try:
        client.connect(
            hostname=parsed.hostname,
            port=parsed.port or DEFAULT_SFTP_PORT,
            username=login,
            password=password or None,
            timeout=CONNECT_TIMEOUT,
        )
    except Exception:
        client.close()
        raise
    return client


def _fetch_sftp(parsed, binary, env_prefix):
    path = unquote(parsed.path or "")
    client = _sftp_client(parsed, env_prefix)
    try:
        with client.open_sftp() as sftp, sftp.open(path, "rb") as handle:
            payload = handle.read()
    finally:
        client.close()
    return payload if binary else payload.decode("utf-8", errors="replace")


def _fetch_sftp_files(parsed, files, env_prefix):
    directory = "/" + _remote_directory(parsed)
    result = {}
    client = _sftp_client(parsed, env_prefix)
    try:
        with client.open_sftp() as sftp:
            for name in files:
                try:
                    with sftp.open(posixpath.join(directory, name), "rb") as handle:
                        result[name] = handle.read()
                except FileNotFoundError:
                    result[name] = None
    finally:
        client.close()
    return result


# --- HTTP ---------------------------------------------------------------------


def _fetch_http(uri, binary):
    import requests

    response = requests.get(uri, timeout=120)
    response.raise_for_status()
    if binary:
        return response.content
    response.encoding = response.encoding or "utf-8"
    return response.text


def _fetch_http_files(uri, files):
    import requests

    base = uri if uri.endswith("/") else uri + "/"
    result = {}
    for name in files:
        response = requests.get(urljoin(base, name), timeout=120)
        if response.status_code == 404:
            result[name] = None
            continue
        response.raise_for_status()
        result[name] = response.content
    return result


# --- File locali --------------------------------------------------------------


def _local_source_dir(local_dir_env):
    """Directory a cui sono confinati i percorsi locali, o None se disabilitati."""
    allowed = os.environ.get(local_dir_env) if local_dir_env else None
    if not allowed:
        return None
    return os.path.realpath(allowed)


def _confined_local_path(path, local_dir_env):
    allowed_dir = _local_source_dir(local_dir_env)
    if allowed_dir is None:
        if local_dir_env:
            hint = (
                f"impostare {local_dir_env} alla directory consentita per abilitarle."
            )
        else:
            hint = "non è prevista una directory consentita per questo sync."
        raise ValueError(
            "Le sorgenti locali (file:// o un percorso semplice) sono "
            f"disabilitate: {hint}"
        )
    resolved = os.path.realpath(path)
    if os.path.commonpath([resolved, allowed_dir]) != allowed_dir:
        raise ValueError(
            f"Il percorso {path!r} è fuori dalla directory consentita per le "
            f"sorgenti locali ({allowed_dir})."
        )
    return resolved


def _read_local(path, binary, local_dir_env):
    resolved = _confined_local_path(path, local_dir_env)
    if binary:
        with open(resolved, "rb") as handle:
            return handle.read()
    with open(resolved, encoding="utf-8", errors="replace") as handle:
        return handle.read()


def _read_local_files(path, files, local_dir_env):
    directory = _confined_local_path(path, local_dir_env)
    if not os.path.isdir(directory):
        raise NotADirectoryError(f"{path!r} non è una directory.")
    result = {}
    for name in files:
        file_path = os.path.join(directory, name)
        if os.path.isfile(file_path):
            with open(file_path, "rb") as handle:
                result[name] = handle.read()
        else:
            result[name] = None
    return result


# --- API pubblica -------------------------------------------------------------


def _local_path(uri, parsed):
    """Il percorso locale indicato dalla URI, o None se la URI è remota.

    Su Windows ``C:\\...`` verrebbe letto come schema ``c``: un percorso locale
    ha sempre schema vuoto, di una lettera o ``file``.
    """
    scheme = parsed.scheme.lower()
    if not scheme or len(scheme) == 1:
        return uri
    if scheme == "file":
        return unquote(parsed.path)
    return None


def _unsupported(scheme):
    return ValueError(
        f"Schema {scheme!r} non supportato per la sorgente. "
        "Usare ftps, sftp, http(s), file o un percorso locale."
    )


def _fetch(uri, binary, env_prefix, local_dir_env):
    parsed = urlparse(uri)
    scheme = parsed.scheme.lower()
    local = _local_path(uri, parsed)
    if local is not None:
        return _read_local(local, binary, local_dir_env)
    if scheme in ("ftps", "ftpes"):
        return _fetch_ftps(parsed, binary, env_prefix)
    if scheme == "sftp":
        return _fetch_sftp(parsed, binary, env_prefix)
    if scheme in ("http", "https"):
        return _fetch_http(uri, binary)
    raise _unsupported(scheme)


def fetch_text(uri, env_prefix=None, local_dir_env=None):
    """Recupera il file indicato dalla URI e lo restituisce come stringa."""
    return _fetch(uri, False, env_prefix, local_dir_env)


def fetch_bytes(uri, env_prefix=None, local_dir_env=None):
    """Recupera il file indicato dalla URI e lo restituisce come byte."""
    return _fetch(uri, True, env_prefix, local_dir_env)


def fetch_files(base_uri, files, env_prefix=None, local_dir_env=None):
    """Recupera più file della stessa directory, con una sola connessione.

    ``base_uri`` indica la directory; ``files`` è un dict nome → obbligatorio
    (oppure un elenco di nomi, tutti obbligatori). Restituisce un dict
    nome → byte, con ``None`` per i file opzionali non trovati. Se manca un file
    obbligatorio alza ``FileNotFoundError`` elencandoli tutti: meglio fermarsi
    che sincronizzare dati parziali.
    """
    files = _normalize_files(files)
    parsed = urlparse(base_uri)
    scheme = parsed.scheme.lower()
    local = _local_path(base_uri, parsed)
    if local is not None:
        result = _read_local_files(local, files, local_dir_env)
    elif scheme in ("ftps", "ftpes"):
        result = _fetch_ftps_files(parsed, files, env_prefix)
    elif scheme == "sftp":
        result = _fetch_sftp_files(parsed, files, env_prefix)
    elif scheme in ("http", "https"):
        result = _fetch_http_files(base_uri, files)
    else:
        raise _unsupported(scheme)
    return _check_missing(base_uri, files, result)
