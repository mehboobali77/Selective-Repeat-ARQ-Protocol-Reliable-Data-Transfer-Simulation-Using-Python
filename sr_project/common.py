"""Shared helpers: newline-delimited JSON messages over TCP streams."""
import json

def send_msg(sock, obj):
    sock.sendall((json.dumps(obj) + "\n").encode())

def recv_msgs(sock):
    """Generator yielding decoded JSON messages from a TCP stream."""
    buf = b""
    while True:
        try:
            chunk = sock.recv(4096)
        except OSError:
            return
        if not chunk:
            return
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if line:
                yield json.loads(line)
