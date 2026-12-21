Changelog
=========


1.0.11 (unreleased)
-------------------

- Nothing changed yet.


1.0.10 (2026-12-21)
-------------------

- New ``redturtle.rsync.transport`` module, shared by the sync add-ons to fetch
  their source from ``ftps://``, ``sftp://``, ``http(s)://`` or a confined local
  path: ``fetch_text``/``fetch_bytes`` for a single file and ``fetch_files`` for
  several files of the same remote directory over a single connection.
  Credentials come from the URI, then from ``<PREFIX>_USERNAME``/``<PREFIX>_PASSWORD``
  environment variables, then from ``~/.netrc``. FTPS reuses the TLS session on
  the data channel and verifies the server certificate (system CAs or
  ``<PREFIX>_CAFILE``; explicit opt-out with ``<PREFIX>_TLS_VERIFY=false``).
  [mamico]


1.0.9 (2026-10-13)
------------------

- Enable timestamp logging.
  [cekk]


1.0.8 (2026-06-15)
------------------

- fix: remove wrong logger redefinition in adapter.py.
  [cekk]


1.0.7 (2026-01-20)
------------------

- Log exceptions.
  [cekk]


1.0.6 (2026-01-14)
------------------

- Fix mail send coding.
  [cekk]
- Add customizable last step (end_actions).
  [cekk]

1.0.5 (2026-01-07)
------------------

- Add translations.
  [cekk]


1.0.4 (2025-12-17)
------------------

- Add intermediate commit option.
  [cekk]


1.0.3 (2025-11-24)
------------------

- Do not reindex updated objects if not necessary.
  [cekk]


1.0.2 (2025-11-20)
------------------

- Fix return value.
  [cekk]


1.0.1 (2025-10-15)
------------------

- Fix log when there is no data to sync (from WARNING to INFO).
  [cekk]


1.0.0 (2025-09-23)
------------------

- Initial release.
  [cekk]
