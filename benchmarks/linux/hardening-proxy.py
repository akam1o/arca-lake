#!/usr/bin/env python3
"""Private test proxy for the post-0.2.1 hardening check B3 (plan:
docs/verification/post-0.2.1-hardening.md). It sits in front of one test
storage node, which is registered at the proxy's address. It is a test
process: it changes nothing in the product and needs no product API.

The mode is read from a JSON control file every 200 ms:

  {"mode": "pass"}
      forward bytes unchanged (TLS stays end to end between the caller and
      the node);
  {"mode": "grpc-error", "messages": [{"code": 13, "text": "..."}, ...]}
      close every forwarded connection; terminate new ones here (TLS with
      --cert/--key, a node certificate of the run's test CA, ALPN h2; or
      plaintext with --plaintext, for the local tests) and answer every
      HTTP/2 stream with a trailers-only gRPC response whose status and
      message rotate through `messages`, one per stream, then reset it.

Every answered stream is logged (stream number, message index) to
--log as one JSON line.

  hardening-proxy.py --listen HOST:PORT --target HOST:PORT --control FILE
                     --log FILE [--cert C --key K | --plaintext]
"""

import argparse
import asyncio
import json
import os
import ssl
import struct
import time

PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
DATA, HEADERS, RST_STREAM, SETTINGS, PING, GOAWAY, WINDOW_UPDATE, CONTINUATION = 0, 1, 3, 4, 6, 7, 8, 9
END_STREAM, END_HEADERS, ACK, PADDED, PRIORITY = 0x1, 0x4, 0x1, 0x8, 0x20


# --- HTTP/2 framing and the HPACK subset this responder needs --------------

def frame(ftype, flags, stream, payload=b""):
    return struct.pack(">I", len(payload))[1:] + bytes([ftype, flags]) + struct.pack(">I", stream & 0x7FFFFFFF) + payload


def parse_frames(buf):
    """Complete frames at the start of `buf`: ([(type, flags, stream,
    payload)], rest)."""
    frames = []
    while len(buf) >= 9:
        length = int.from_bytes(buf[:3], "big")
        if len(buf) < 9 + length:
            break
        ftype, flags = buf[3], buf[4]
        stream = int.from_bytes(buf[5:9], "big") & 0x7FFFFFFF
        frames.append((ftype, flags, stream, bytes(buf[9:9 + length])))
        buf = buf[9 + length:]
    return frames, buf


def hpack_int(value, prefix_bits, first=0):
    """RFC 7541 §5.1 integer with an N-bit prefix."""
    limit = (1 << prefix_bits) - 1
    if value < limit:
        return bytes([first | value])
    out = [first | limit]
    value -= limit
    while value >= 128:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def hpack_literal(name, value):
    """Literal header field without indexing, new name, no Huffman (RFC
    7541 §6.2.2): it never touches the decoder's dynamic table."""
    n, v = name.encode(), value.encode()
    return b"\x00" + hpack_int(len(n), 7) + n + hpack_int(len(v), 7) + v


def grpc_percent(text):
    """The grpc-message encoding: UTF-8, bytes outside 0x20-0x7E and `%`
    percent-encoded."""
    return "".join(chr(b) if 0x20 <= b <= 0x7E and b != 0x25 else f"%{b:02X}" for b in text.encode())


def trailers_only(code, text):
    """Header block of a trailers-only gRPC response."""
    return (b"\x88"  # :status 200 (static table index 8)
            + hpack_literal("content-type", "application/grpc")
            + hpack_literal("grpc-status", str(code))
            + hpack_literal("grpc-message", grpc_percent(text)))


def responder_reply(ftype, flags, stream, payload, state):
    """Frames to send for one received frame (a pure function of the frame
    and `state`: answered streams, the next message index, the messages)."""
    out = []
    if ftype == SETTINGS and not flags & ACK:
        out.append(frame(SETTINGS, ACK, 0))
    elif ftype == PING and not flags & ACK:
        out.append(frame(PING, ACK, 0, payload))
    elif ftype in (HEADERS, CONTINUATION) and stream not in state["answered"]:
        # Answer once the request's header block is complete (no frame may
        # be sent on the connection between HEADERS and its CONTINUATIONs).
        if not flags & END_HEADERS:
            return out
        msgs = state["messages"] or [{"code": 13, "text": "hardening proxy"}]
        i = state["next"] % len(msgs)
        state["next"] += 1
        state["answered"].add(stream)
        m = msgs[i]
        out.append(frame(HEADERS, END_STREAM | END_HEADERS, stream, trailers_only(m["code"], m["text"])))
        out.append(frame(RST_STREAM, 0, stream, struct.pack(">I", 0)))  # NO_ERROR
        # The list shrinks as classes are stored: the head of the text says
        # which message the index was.
        state["log"].append({"t": round(time.time(), 3), "stream": stream, "message": i,
                             "head": m["text"][:24]})
    return out


# --- the proxy --------------------------------------------------------------

class Proxy:
    def __init__(self, args):
        self.args = args
        self.mode = {"mode": "pass"}
        self.conns = set()  # every open connection, forwarded or answered
        self.tls = None
        if not args.plaintext:
            self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.tls.load_cert_chain(args.cert, args.key)
            self.tls.set_alpn_protocols(["h2"])

    def read_control(self):
        try:
            with open(self.args.control) as f:
                return json.load(f)
        except (OSError, ValueError):
            return {"mode": "pass"}

    async def watch(self):
        while True:
            m = self.read_control()
            if m.get("mode") != self.mode.get("mode") or m.get("messages") != self.mode.get("messages"):
                self.mode = m
                for w in list(self.conns):  # a new mode: old connections go
                    w.close()
                self.conns.clear()
                self.note({"mode": m.get("mode"), "messages": len(m.get("messages") or [])})
            await asyncio.sleep(0.2)

    def note(self, rec):
        with open(self.args.log, "a") as f:
            f.write(json.dumps({"t": round(time.time(), 3), **rec}) + "\n")

    async def handle(self, reader, writer):
        if self.mode.get("mode") == "grpc-error":
            await self.respond(reader, writer)
        else:
            await self.forward(reader, writer)

    async def forward(self, reader, writer):
        host, port = self.args.target.rsplit(":", 1)
        try:
            ur, uw = await asyncio.open_connection(host, int(port))
        except OSError:
            writer.close()
            return
        self.conns.update({writer, uw})

        async def pump(r, w):
            try:
                while data := await r.read(65536):
                    w.write(data)
                    await w.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                w.close()
        await asyncio.gather(pump(reader, uw), pump(ur, writer))
        self.conns.discard(writer)
        self.conns.discard(uw)

    async def respond(self, reader, writer):
        if self.tls is not None:
            try:
                await writer.start_tls(self.tls)
            except (OSError, ssl.SSLError):
                writer.close()
                return
        self.conns.add(writer)
        state = {"answered": set(), "next": 0, "messages": self.mode.get("messages") or [], "log": []}
        self.mode.setdefault("_next", 0)
        try:
            pre = await reader.readexactly(len(PREFACE))
            if pre != PREFACE:
                writer.close()
                return
            # Large windows: the caller never waits on flow control.
            writer.write(frame(SETTINGS, 0, 0, struct.pack(">HI", 4, 1 << 24)))
            writer.write(frame(WINDOW_UPDATE, 0, 0, struct.pack(">I", (1 << 30))))
            buf = b""
            while data := await reader.read(65536):
                buf += data
                frames, buf = parse_frames(buf)
                outs = []
                for f in frames:
                    # The rotation is shared across connections.
                    state["next"] = self.mode["_next"]
                    outs += responder_reply(*f, state)
                    self.mode["_next"] = state["next"]
                # Logged before it is sent: the evidence never lags what the
                # caller sees.
                for rec in state["log"]:
                    self.note(rec)
                state["log"].clear()
                for out in outs:
                    writer.write(out)
                await writer.drain()
        except (OSError, asyncio.IncompleteReadError, ssl.SSLError):
            pass
        finally:
            self.conns.discard(writer)
            writer.close()

    async def main(self):
        host, port = self.args.listen.rsplit(":", 1)
        server = await asyncio.start_server(self.handle, host, int(port))
        self.note({"listening": self.args.listen, "pid": os.getpid()})
        async with server:
            await asyncio.gather(server.serve_forever(), self.watch())


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--listen", required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--control", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--cert")
    p.add_argument("--key")
    p.add_argument("--plaintext", action="store_true")
    args = p.parse_args()
    if not args.plaintext and not (args.cert and args.key):
        p.error("--cert and --key, or --plaintext")
    asyncio.run(Proxy(args).main())


if __name__ == "__main__":
    main()
