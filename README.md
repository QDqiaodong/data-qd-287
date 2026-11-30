# Incremental archive retention

`Archive.capture` reads an immutable input image of at most 16 MiB and creates a named full or incremental restore point. An incremental point records changed 4 KiB blocks, its final length, and an image digest. `restore` resolves the ancestor chain, verifies each reconstruction and only then publishes the output to a previously unused path. `prune` takes the full set of points to retain, protects every ancestor needed to restore them, and removes other points in a transaction. An unknown retained point aborts pruning.

One trusted SQLite database holds the catalog and block bytes. The archive is intended for small, stable regular-file images. Restore uses bounded in-memory reconstruction and a local filesystem supporting hard links. Pruning releases logical block rows for SQLite reuse. It does not promise that the database file shrinks. The demo uses synthetic blocks and temporary files.

Python 3.9+ and the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
delta_blocks=1 pruned=('discard',) bad_retention_rejected=True restored=(8192, 'A', 'C')
```
