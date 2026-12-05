"""Unreliable channel: sits between sender and receiver.
Listens for the sender on one socket, connects to the receiver on another,
and randomly drops or delays data packets (delay causes reordering).
Usage: python channel.py [--loss 0.3] [--max-delay 0.5]
"""
import argparse, random, socket, threading
from common import send_msg, recv_msgs


def run(listen_port, rcv_port, loss, max_delay, seed):
    rng = random.Random(seed)
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", listen_port)); srv.listen(1)
    print(f"[CH ] waiting for sender on {listen_port} (loss={loss}, max_delay={max_delay}s)")
    sender_conn, _ = srv.accept()                                 # socket 1: sender side
    rcv_conn = socket.create_connection(("127.0.0.1", rcv_port))  # socket 2: receiver side
    send_lock = threading.Lock()
    pending = []

    def forward(msg):
        with send_lock:
            send_msg(rcv_conn, msg)

    for msg in recv_msgs(sender_conn):
        if msg.get("type") == "FIN":          # control message: always forward,
            for t in pending: t.join()        # after delayed packets are flushed
            forward(msg); print("[CH ] FIN forwarded"); break
        seq = msg["seq"]
        if rng.random() < loss:
            print(f"[CH ] DROP  seq {seq}")
            continue
        d = rng.uniform(0, max_delay)
        print(f"[CH ] FWD   seq {seq} (delay {d:.2f}s)")
        t = threading.Timer(d, forward, args=(msg,))
        t.start(); pending.append(t)
    sender_conn.close(); rcv_conn.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--listen-port", type=int, default=5000)
    p.add_argument("--rcv-port", type=int, default=6000)
    p.add_argument("--loss", type=float, default=0.3)
    p.add_argument("--max-delay", type=float, default=0.5)
    p.add_argument("--seed", type=int, default=None)
    a = p.parse_args()
    run(a.listen_port, a.rcv_port, a.loss, a.max_delay, a.seed)
