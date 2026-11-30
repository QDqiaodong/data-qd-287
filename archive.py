"""Store incremental backup points and protect the ancestry of retained restores."""
import hashlib
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory


BLOCK = 4096
MAX_IMAGE = 16 * 1024 * 1024


class CorruptBackup(Exception):
    pass


class Archive:
    def __init__(self, path):
        self.path = Path(path)
        with closing(self._open()) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS point (name TEXT PRIMARY KEY NOT NULL, '
                       'parent TEXT REFERENCES point(name), digest TEXT NOT NULL, size INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS blocks (name TEXT REFERENCES point(name) ON DELETE CASCADE, '
                       'idx INTEGER NOT NULL, contents BLOB NOT NULL, PRIMARY KEY(name,idx))')

    def _open(self):
        db = sqlite3.connect(self.path, timeout=2)
        db.execute('PRAGMA foreign_keys=ON')
        return db

    @staticmethod
    def _chain(db, name):
        seen = set()
        while name is not None:
            if name in seen:
                raise CorruptBackup('cycle in backup ancestry')
            seen.add(name)
            row = db.execute('SELECT parent,digest,size FROM point WHERE name=?', (name,)).fetchone()
            if row is None:
                raise KeyError(name)
            yield (name, *row)
            name = row[0]

    def _materialize(self, db, name):
        chain = tuple(self._chain(db, name))
        if not chain:
            raise KeyError(name)
        data = bytearray()
        for step, _, digest, length in reversed(chain):
            if type(length) is not int or not 0 <= length <= MAX_IMAGE:
                raise CorruptBackup(step)
            del data[length:]
            if len(data) < length:
                data.extend(bytes(length - len(data)))
            for index, chunk in db.execute('SELECT idx,contents FROM blocks WHERE name=?', (step,)):
                position = index * BLOCK
                if not 0 <= position < length or len(chunk) != min(BLOCK, length - position):
                    raise CorruptBackup(step)
                data[position:position + len(chunk)] = chunk
            if hashlib.sha256(data).hexdigest() != digest:
                raise CorruptBackup(step)
        return data

    def capture(self, name, source, *, parent=None):
        if not isinstance(name, str) or not name:
            raise ValueError('point requires an ID')
        with open(source, 'rb') as file:
            image = file.read(MAX_IMAGE + 1)
        if len(image) > MAX_IMAGE:
            raise ValueError('image exceeds backup limit')
        with closing(self._open()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            previous = self._materialize(db, parent) if parent is not None else b''
            db.execute('INSERT INTO point VALUES (?,?,?,?)',
                       (name, parent, hashlib.sha256(image).hexdigest(), len(image)))
            changed = 0
            for offset in range(0, len(image), BLOCK):
                data = image[offset:offset + BLOCK]
                if data == previous[offset:offset + len(data)]:
                    continue
                db.execute('INSERT INTO blocks VALUES (?,?,?)', (name, offset // BLOCK, data))
                changed += 1
            return changed

    def restore(self, name, target):
        target = Path(target)
        with closing(self._open()) as db, db:
            db.execute('BEGIN')
            data = self._materialize(db, name)
        with TemporaryDirectory(dir=target.parent) as work:
            staged = Path(work) / 'restored.bin'
            staged.write_bytes(data)
            os.link(staged, target)

    def prune(self, retain):
        """Remove everything outside the retained points and their ancestor closure."""
        retain = tuple(retain)
        if not retain or any(not isinstance(name, str) or not name for name in retain):
            raise ValueError('state at least one retained point ID')
        with closing(self._open()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            protected = {step for name in retain for step, *_ in self._chain(db, name)}
            pending = {name: parent for name, parent in db.execute('SELECT name,parent FROM point')
                       if name not in protected}
            removed = []
            while pending:
                ancestors = set(pending.values())
                leaves = sorted(pending.keys() - ancestors)
                if not leaves:
                    raise CorruptBackup('cycle in unretained points')
                for name in leaves:
                    db.execute('DELETE FROM point WHERE name=?', (name,))
                    del pending[name]
                    removed.append(name)
            return tuple(removed)
