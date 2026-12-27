"""The outcome ledger (plan §9 P1): every data-plane attempt of the run,
written as it happens, so that integrity (C5) can be judged after any stop.

One JSON record per line, each carrying a CRC-32 of its body; every record
is flushed and ``fsync``ed before the code it describes goes on (an
``intent`` before the request is sent, an ``outcome`` after its answer is
read). A record that cannot be written raises ``LedgerFailure``; the load
then stops (reason ``ledger-failure``) and sends nothing more.

Concurrent writers share their fsyncs (L-T14, group commit): each line is
written and flushed in order under the lock, and a writer returns once a
sync begun after its flush has succeeded. A killed process leaves at most
its last line torn (the flushes are serialized); a crash of the host or VM
may lose the lines flushed but not yet synced (up to one per writer),
which the reader takes as a clean prefix, as the filesystem keeps one.

Records:

- ``intent``: run, operation, attempt, key, op (PUT, DELETE, GET, LIST),
  the body's identity (``version`` and ``sha256`` for a PUT), stage, kind
  (``op``, ``retry``, ``probe``, ``list``, ``verify``), the wall time.
- ``outcome``: the same ids, ``status`` (HTTP status or 0), ``result``
  (``ack``, ``refused``, ``unknown``, ``not-sent``, ``missing``,
  ``found``, ``unexpected``), the wall time, the rate and concurrency
  waits, the response time. ``not-sent``: no connection could be made, so
  nothing reached the server.
- ``check``: the verification's verdict on a key (``match``,
  ``mismatch``, ``unread``).

The bucket's own requests are recorded too (op ``BUCKET-PUT``, ``LIST``);
they change no key.

Reading (``read``): a line whose CRC does not match, or that does not
parse, is corruption and an error, except the file's last line when it has
no newline (a write cut by a stop): that torn tail is reported, never
parsed. A torn intent's request was never sent (an intent is durable
before sending); a torn outcome leaves its intent without an outcome,
so that attempt is unknown. An intent without an outcome is
never taken as done or as not done: its key gets both states as
candidates.

Expected state (``expected``): per key, the set of states it may be in,
each ``("absent",)`` or ``("body", version, sha256)``. Operations on one
key are serialised by the load (one at a time per key, in operation-id
order). An acknowledged PUT or DELETE sets the state; a refused one
(``503 SlowDown``, rejected before the write) or a ``not-sent`` one
leaves it; an unknown one
adds its state to the candidates. ``verify`` then reads each key and
checks the body against them.
"""

import json
import os
import re
import threading
import zlib


class LedgerFailure(Exception):
    """The ledger could not be written or read safely."""


def _line(rec):
    body = json.dumps(rec, sort_keys=True, separators=(",", ":"))
    return f"{zlib.crc32(body.encode()):08x} {body}\n"


class Ledger:
    """An append-only ledger file, created exclusively (never reopened)."""

    def __init__(self, path, run_id, opener=open):
        self.path = path
        self.run_id = run_id
        self._lock = threading.Lock()
        self._failed = None
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            raise LedgerFailure(f"{path} exists: a run's ledger is never reopened") from None
        os.close(fd)
        self._f = opener(path, "a")
        self._op = 0
        # Group commit (L-T14): each line written and flushed under the
        # lock (the file always ends at a line's end when it is free), its
        # fsync shared. One writer at a time syncs every line flushed before
        # it began, outside the lock; the others wait for a sync that covers
        # theirs. ``_written`` counts the lines flushed, ``_synced`` those
        # made durable.
        self._synced_cv = threading.Condition(self._lock)
        self._written = self._synced = 0
        self._syncing = False

    def next_operation(self):
        with self._lock:
            self._op += 1
            return self._op

    def write(self, rec):
        """Append ``rec`` durably (fsynced before it returns), or raise
        ``LedgerFailure`` (and keep failing: a ledger that failed once is not
        written again)."""
        line = _line(dict(rec, run=self.run_id))
        with self._lock:
            if self._failed:
                raise LedgerFailure(self._failed)
            try:
                self._f.write(line)
                self._f.flush()
            except (OSError, ValueError) as e:
                self._failed = f"ledger write failed: {e}"
                raise LedgerFailure(self._failed) from e
            self._written += 1
            mine = self._written
            while self._synced < mine:
                if self._failed:
                    raise LedgerFailure(self._failed)
                if self._syncing:
                    self._synced_cv.wait()
                    continue
                self._syncing, upto = True, self._written
                self._lock.release()
                try:
                    os.fsync(self._f.fileno())
                    err = None
                except (OSError, ValueError) as e:
                    err = e
                finally:
                    self._lock.acquire()
                    self._syncing = False
                    self._synced_cv.notify_all()
                if err is not None:
                    self._failed = f"ledger write failed: {err}"
                    raise LedgerFailure(self._failed) from err
                self._synced = max(self._synced, upto)
            # Durable, but the ledger failed meanwhile: never a success after
            # a failure.
            if self._failed:
                raise LedgerFailure(self._failed)

    def close(self):
        with self._lock:
            while self._syncing:
                self._synced_cv.wait()
            try:
                self._f.close()
            except OSError:
                pass


def read(path):
    """``(records, torn_tail)``: the records in order; ``torn_tail`` the
    text of an unterminated last line (None if the file ends cleanly).
    Corruption anywhere else raises ``LedgerFailure``."""
    with open(path, "rb") as f:
        data = f.read()
    lines = data.split(b"\n")
    torn = None
    if lines and lines[-1] != b"":
        torn = lines[-1].decode(errors="replace")
    lines = lines[:-1]
    out = []
    for n, raw in enumerate(lines, 1):
        try:
            text = raw.decode()
            crc, body = text.split(" ", 1)
            if f"{zlib.crc32(body.encode()):08x}" != crc:
                raise ValueError("crc")
            out.append(json.loads(body))
        except (ValueError, UnicodeDecodeError) as e:
            raise LedgerFailure(f"{path}: line {n} corrupt ({e})") from None
    return out, torn


def complete_end(path, size=None):
    """``(end, torn_tail)``: the byte offset just after the file's last
    complete line (within its first ``size`` bytes when given), each line
    before it checked as ``read`` checks it (its CRC, its JSON), read line
    by line (never whole); ``torn_tail`` as ``read``'s. Corruption raises
    ``LedgerFailure``."""
    end, torn = 0, None
    with open(path, "rb") as f:
        for n, raw in enumerate(f, 1):
            if size is not None and end + len(raw) > size:
                raw = raw[:size - end]
                if raw:
                    torn = raw.decode(errors="replace")
                break
            if not raw.endswith(b"\n"):
                torn = raw.decode(errors="replace")
                break
            try:
                crc, body = raw[:-1].decode().split(" ", 1)
                if f"{zlib.crc32(body.encode()):08x}" != crc:
                    raise ValueError("crc")
                json.loads(body)
            except (ValueError, UnicodeDecodeError) as e:
                raise LedgerFailure(f"{path}: line {n} corrupt ({e})") from None
            end += len(raw)
    return end, torn


_WRITE = (b'"op":"PUT"', b'"op":"DELETE"')
_OP_ID, _ATTEMPT = re.compile(rb'"op_id":(\d+)[,}]'), re.compile(rb'"attempt":(\d+)[,}]')


def part_of(key, parts):
    """The part (0 to ``parts`` - 1) of ``key``: its CRC-32's remainder."""
    return zlib.crc32(key.encode()) % parts


def expected_parts(path, end, parts, workdir):
    """``(part, state, unresolved)`` for each part in turn: ``expected`` of
    the writes (PUT, DELETE) of the part's keys (``part_of``), read from
    ``path`` up to ``end`` (``complete_end``'s, the lines before it already
    checked). One pass over the ledger, line by line, writes each part's
    writes and their outcomes to a file of its own in ``workdir`` (an empty
    directory, removed at the end); each part is then read from its file alone, so
    a part's memory follows its keys, never the ledger's length, and the
    ledger is read once. Every line is as ``_line`` wrote it (its CRC
    checked), so a line without the text of a write's intent or of an
    outcome is neither. An outcome is taken for the first intent of its
    ``(op_id, attempt)`` (the load writes one of each)."""
    names = [os.path.join(workdir, f"{j}.jsonl") for j in range(parts)]
    try:
        files = [open(n, "w") for n in names]
        try:
            open_ = {}  # (op_id, attempt) of a write without its outcome yet -> its part
            pos = 0
            with open(path, "rb") as f:
                for raw in f:
                    pos += len(raw)
                    if pos > end:
                        break
                    if b'"type":"intent"' in raw:
                        if not (_WRITE[0] in raw or _WRITE[1] in raw):
                            continue
                        r = json.loads(raw[:-1].split(b" ", 1)[1])
                        if r.get("type") == "intent" and r["op"] in ("PUT", "DELETE"):
                            j = part_of(r["key"], parts)
                            open_[(r["op_id"], r["attempt"])] = j
                            files[j].write(json.dumps([r["op_id"], r["attempt"], r["op"], r["key"], r.get("version"),
                                                       r.get("sha256")]) + "\n")
                    elif open_ and b'"type":"outcome"' in raw:
                        a, o = _ATTEMPT.search(raw), _OP_ID.search(raw)
                        j = open_.pop((int(o.group(1)), int(a.group(1))), None) if a and o else None
                        if j is not None:
                            r = json.loads(raw[:-1].split(b" ", 1)[1])
                            files[j].write(json.dumps([r["op_id"], r["attempt"], r["result"]]) + "\n")
        finally:
            for x in files:
                x.close()
        for j, name in enumerate(names):
            intents, outcomes = {}, {}
            with open(name) as f:
                for line in f:
                    x = json.loads(line)
                    if len(x) == 6:
                        intents[(x[0], x[1])] = tuple(x[2:])
                    else:
                        outcomes[(x[0], x[1])] = x[2]
            os.remove(name)
            yield (j,) + _expected(intents, outcomes, None)
            del intents, outcomes
    finally:
        for name in names:
            try:
                os.remove(name)
            except FileNotFoundError:
                pass
        os.rmdir(workdir)


ABSENT = ("absent",)


def expected(records, initial=None):
    """Per key the candidate states after the recorded operations, and the
    list of attempts with no outcome. ``initial``: key -> state before the
    ledger (default absent)."""
    intents, outcomes = {}, {}
    for r in records:
        if r.get("type") == "intent":
            if r["op"] in ("PUT", "DELETE"):
                intents[(r["op_id"], r["attempt"])] = (r["op"], r["key"], r.get("version"), r.get("sha256"))
        elif r.get("type") == "outcome":
            outcomes[(r["op_id"], r["attempt"])] = r["result"]
    return _expected(intents, outcomes, initial)


def _expected(intents, outcomes, initial):
    """``expected`` from the writes' intents (``(op_id, attempt)`` ->
    ``(op, key, version, sha256)``) and the outcomes' results."""
    state = {}
    pending = {}  # key -> states of writes whose outcome is unknown
    unresolved = []
    for k in sorted(intents):
        op, key, version, sha = intents[k]
        cur = state.setdefault(key, {(initial or {}).get(key, ABSENT)})
        new = ("body", version, sha) if op == "PUT" else ABSENT
        o = outcomes.get(k)
        if o is None:
            unresolved.append(k)
            cur.add(new)
            pending.setdefault(key, set()).add(new)
        elif o == "ack":
            # An earlier write of unknown outcome may still be applied after
            # this one (a delayed request): its state stays a candidate.
            state[key] = {new} | pending.get(key, set())
        elif o in ("refused", "not-sent"):
            pass
        else:
            cur.add(new)
            pending.setdefault(key, set()).add(new)
    return state, unresolved


def acknowledged(records, op, stage=None):
    """Keys of the operations ``op`` acknowledged (in ``stage`` if given)."""
    intents = lookup(records, "intent")
    keys = []
    for r in of_type(records, "outcome"):
        if r["result"] == "ack":
            i = intents.get((r["op_id"], r["attempt"]))
            if i and i["op"] == op and (stage is None or i.get("stage") == stage):
                keys.append(i["key"])
    return keys


# -- the operator's copy of a ledger (L-T5) -------------------------------------

_TYPES = {"intent": 1, "outcome": 2, "check": 3}
_CHUNK = 4096


def _join_key(r):
    """``op_id << 3 | attempt`` of a record with an integer ``op_id`` (0 or
    more) and ``attempt`` (0 to 7), else -1 (``Records`` then looks such a
    type of record up as a plain dict does)."""
    o, a = r.get("op_id"), r.get("attempt")
    if type(o) is int and type(a) is int and 0 <= o < 1 << 59 and 0 <= a <= 7:
        return o << 3 | a
    return -1


class Records:
    """A ledger's records as the operator keeps them (r110-l-plan.md L-T5:
    never a list of a dict per record): their JSON in zlib-compressed chunks
    of ``_CHUNK`` records, and per record its type and ``(op_id, attempt)``
    in typed arrays. A sequence of the records as dicts, each decoded when
    read (equal to the parsed line's), in order; records are only appended.
    ``view()`` is the records so far, never growing. ``lookup(type)`` is the
    dict ``{(op_id, attempt): record}`` of that type (the last one of a pair
    wins, as a dict comprehension's) without holding the records. A
    record that is not an object makes every helper read the records as a
    list's (``_plain``), raising as it did."""

    def __init__(self):
        import array
        self._chunks = []  # compressed chunks
        self._open = []  # bodies of the chunk being filled
        self._type = array.array("b")
        self._key = array.array("q")
        self._n = None  # a view's length (None: the whole, growing)
        self._base = self
        self._cache = {}
        self._lookups = {}
        self._plain = False
        self._first_missing = {}  # (type code, field): the first record without it

    # -- filling ----------------------------------------------------------

    def append_body(self, body, rec=None):
        """Append one record from its JSON text (bytes); ``rec`` its parse
        when already made."""
        if self._base is not self or self._n is not None:
            raise TypeError("a view of a ledger is never appended to")
        rec = json.loads(body) if rec is None else rec
        i = len(self._type)
        if isinstance(rec, dict):
            t = rec.get("type")
            code = _TYPES.get(t, 0) if type(t) is str else 0
            key = _join_key(rec)
            if code:
                for f in _FIELDS:
                    if f not in rec:
                        self._first_missing.setdefault((code, f), i)
        else:
            self._plain, code, key = True, 0, -1
        self._type.append(code)
        self._key.append(key)
        self._open.append(body)
        if len(self._open) == _CHUNK:
            self._chunks.append(zlib.compress(b"\n".join(self._open), 1))
            self._open = []
        self._lookups.clear()

    def append(self, rec):
        self.append_body(json.dumps(rec, sort_keys=True, separators=(",", ":")).encode(), rec)

    @classmethod
    def of(cls, records):
        """A ``Records`` of an iterable of dicts (of a ``Records``, its
        view: it does not grow)."""
        if isinstance(records, Records):
            return records.view()
        out = cls()
        for r in records:
            out.append(r)
        return out

    def view(self):
        """The records so far: a sequence that does not grow."""
        v = object.__new__(Records)
        v.__dict__.update(_base=self._base, _n=len(self), _cache={}, _lookups={})
        return v

    # -- reading ----------------------------------------------------------

    def __len__(self):
        return len(self._base._type) if self._n is None else self._n

    def __bool__(self):
        return len(self) > 0

    def _lines(self, c):
        b = self._base
        if c == len(b._chunks):
            return b._open
        got = self._cache.get(c)
        if got is None:
            got = zlib.decompress(b._chunks[c]).split(b"\n")
            if len(self._cache) >= 4:
                self._cache.pop(next(iter(self._cache)))
            self._cache[c] = got
        return got

    def _body(self, i):
        return self._lines(i // _CHUNK)[i % _CHUNK]

    def __getitem__(self, i):
        n = len(self)
        if isinstance(i, slice):
            return [self[j] for j in range(*i.indices(n))]
        if i < 0:
            i += n
        if not 0 <= i < n:
            raise IndexError("ledger record index out of range")
        return json.loads(self._body(i))

    def __iter__(self):
        n = len(self)
        for c in range(0, (n + _CHUNK - 1) // _CHUNK):
            lines = self._lines(c)
            yield from _decode(lines[:min(_CHUNK, n - c * _CHUNK)])

    def of_type(self, t):
        """The records of type ``t`` (``intent``, ``outcome``, ``check``),
        in order; only they are decoded."""
        if self._base._plain:
            yield from (r for r in self if r.get("type") == t)
            return
        code, types, n = _TYPES[t], self._base._type, len(self)
        for c in range(0, (n + _CHUNK - 1) // _CHUNK):
            lo = c * _CHUNK
            hi = min(n, lo + _CHUNK)
            if code not in types[lo:hi]:
                continue
            lines = self._lines(c)
            yield from _decode([lines[i - lo] for i in range(lo, hi) if types[i] == code])

    def __eq__(self, other):
        try:
            return len(self) == len(other) and all(a == b for a, b in zip(self, other))
        except TypeError:
            return NotImplemented

    __hash__ = None

    def lookup(self, t):
        if self._base._plain:
            return {(r["op_id"], r["attempt"]): r for r in self if r.get("type") == t}
        got = self._lookups.get(t)
        if got is None:
            got = self._lookups[t] = _Lookup(self, _TYPES[t])
        return got

    def dump_json(self, f):
        """Write the records as ``json.dump(list(self), f, sort_keys=True)``
        does, byte for byte, one record at a time."""
        f.write("[")
        for k, r in enumerate(self):
            if k:
                f.write(", ")
            f.write(json.dumps(r, sort_keys=True))
        f.write("]")


def _decode(bodies):
    """The records of JSON texts (each a whole JSON value, as parsed when
    appended), decoded in one call: each what its own ``json.loads`` gives."""
    return json.loads(b"[" + b",".join(bodies) + b"]") if bodies else []


class _Lookup:
    """``{(op_id, attempt): record}`` of one type of ``Records`` (the last
    record of a pair wins): sorted arrays of the pairs and their records'
    indexes; a record decoded when looked up. If a record of the type has no
    such pair (``_join_key``), the plain dict, as built from every record of
    the type."""

    def __init__(self, recs, code):
        import array
        base, n = recs._base, len(recs)
        self._recs, self._dict, self._code = recs, None, code
        types, keys = base._type, base._key
        pairs = []
        for i in range(n):
            if types[i] == code:
                k = keys[i]
                if k < 0:
                    t = {v: k for k, v in _TYPES.items()}[code]
                    self._dict = {(r["op_id"], r["attempt"]): r for r in recs.of_type(t)}
                    return
                pairs.append(k << 32 | i)
        pairs.sort()
        self._k, self._i = array.array("q"), array.array("q")
        for p in pairs:
            k, i = p >> 32, p & 0xFFFFFFFF
            if self._k and self._k[-1] == k:
                self._i[-1] = i  # the later record of the pair
            else:
                self._k.append(k)
                self._i.append(i)
        del pairs

    def _find(self, k):
        import bisect
        j = bisect.bisect_left(self._k, k)
        return j if j < len(self._k) and self._k[j] == k else None

    def get(self, pair, default=None):
        if self._dict is not None:
            return self._dict.get(pair, default)
        o, a = pair
        if type(o) is not int or type(a) is not int:
            # A key that may equal an int one (1.0, True): the plain dict's
            # lookup, built once.
            t = {v: k for k, v in _TYPES.items()}[self._code]
            self._dict = {(r["op_id"], r["attempt"]): r for r in self._recs.of_type(t)}
            return self._dict.get(pair, default)
        if o < 0 or o >= 1 << 59 or not 0 <= a <= 7:
            return default
        j = self._find(o << 3 | a)
        return default if j is None else self._recs[self._i[j]]

    def __contains__(self, pair):
        return self.get(pair, _MISSING) is not _MISSING


_MISSING = object()


def lookup(records, t):
    """``{(op_id, attempt): record}`` of the records of type ``t``, the last
    of a pair winning: ``Records.lookup`` for a ``Records``, else the dict."""
    if isinstance(records, Records):
        return records.lookup(t)
    return {(r["op_id"], r["attempt"]): r for r in records if r.get("type") == t}


# The fields ``require`` can be asked for.
_FIELDS = ("op_id", "attempt", "wall_ms", "result")


def require(records, t, fields):
    """Raise ``KeyError`` when a record of type ``t`` lacks one of
    ``fields``, as reading it from every record of the type did (a
    ``Records`` knows it without decoding)."""
    if isinstance(records, Records) and not records._base._plain:
        n, first = len(records), records._base._first_missing
        for f in fields:
            if first.get((_TYPES[t], f), n) < n:
                raise KeyError(f)
        return
    for r in records:
        if r.get("type") == t:
            for f in fields:
                r[f]


def count(records, t):
    """The number of records of type ``t``."""
    if isinstance(records, Records) and not records._base._plain:
        return records._base._type[:len(records)].count(_TYPES[t])
    return sum(1 for r in records if r.get("type") == t)


def of_type(records, t):
    """The records of type ``t``, in order."""
    if isinstance(records, Records):
        return records.of_type(t)
    return (r for r in records if r.get("type") == t)


def read_records(path):
    """``(Records, torn_tail)`` of a ledger file as ``read`` checks it (CRC
    and JSON; corruption raises), read line by line."""
    out = Records()
    with open(path, "rb") as f:
        torn = _fill(out, f, path)
    return out, torn


def _fill(out, f, path, first_line=1):
    """Append ``f``'s complete lines to ``out`` (checked as ``read`` does);
    returns an unterminated last line's text (None if none)."""
    for n, raw in enumerate(f, first_line):
        if not raw.endswith(b"\n"):
            return raw.decode(errors="replace")
        try:
            crc, body = raw[:-1].decode().split(" ", 1)
            if f"{zlib.crc32(body.encode()):08x}" != crc:
                raise ValueError("crc")
            rec = json.loads(body)
        except (ValueError, UnicodeDecodeError) as e:
            raise LedgerFailure(f"{path}: line {n} corrupt ({e})") from None
        out.append_body(body.encode(), rec)
    return None


def read_json_array(path, sha=None, piece=1 << 20, most=64 << 20, whole=16 << 20):
    """The records of a saved ``ledger.json`` (a JSON array of them); ``sha``:
    a hashlib object the file's bytes are fed to. A file of at most
    ``whole`` bytes is parsed whole into a list, as before L-T5 (at most
    about 0.1 GB); a longer one into ``Records``, a piece at a time, never
    whole. Anything but an array of objects raises ``ValueError`` (so does
    a record longer than ``most`` characters)."""
    if os.path.getsize(path) <= whole:
        with open(path, "rb") as f:
            raw = f.read()
        if sha is not None:
            sha.update(raw)
        recs = json.loads(raw)
        if not isinstance(recs, list):
            raise ValueError("ledger.json: not a JSON array")
        if not all(isinstance(r, dict) for r in recs):
            raise ValueError("ledger.json: a record that is not an object")
        return recs
    import codecs
    dec, utf8 = json.JSONDecoder(), codecs.getincrementaldecoder("utf-8")()
    out = Records()
    st = {"buf": "", "pos": 0, "eof": False}
    with open(path, "rb") as f:
        def more():
            raw = f.read(piece)
            if sha is not None:
                sha.update(raw)
            st["eof"] = not raw
            st["buf"] = st["buf"][st["pos"]:] + utf8.decode(raw, final=not raw)
            st["pos"] = 0
            if len(st["buf"]) > most:
                raise ValueError("ledger.json: a record longer than the parser's limit")

        def peek():
            # The next character that is not white space ("" at the end).
            while True:
                buf, pos = st["buf"], st["pos"]
                while pos < len(buf) and buf[pos] in " \t\r\n":
                    pos += 1
                st["pos"] = pos
                if pos < len(buf):
                    return buf[pos]
                if st["eof"]:
                    return ""
                more()

        if peek() != "[":
            raise ValueError("ledger.json: not a JSON array")
        st["pos"] += 1
        if peek() == "]":
            st["pos"] += 1
        else:
            while True:
                peek()
                while True:
                    try:
                        rec, end = dec.raw_decode(st["buf"], st["pos"])
                        break
                    except ValueError:
                        if st["eof"]:
                            raise ValueError("ledger.json: a record that does not parse") from None
                        more()
                if not isinstance(rec, dict):
                    raise ValueError("ledger.json: a record that is not an object")
                # Its text as read (the record's JSON, never re-encoded).
                out.append_body(st["buf"][st["pos"]:end].encode(), rec)
                st["pos"] = end
                c = peek()
                st["pos"] += 1
                if c == "]":
                    break
                if c != ",":
                    raise ValueError("ledger.json: not a JSON array of objects")
        if peek() != "":
            raise ValueError("ledger.json: text after the array")
    return out
