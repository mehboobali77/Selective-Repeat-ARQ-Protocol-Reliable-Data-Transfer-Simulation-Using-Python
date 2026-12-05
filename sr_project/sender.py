"""Selective Repeat sender.
Usage: python sender.py [--window 4] [--timeout 1.0] [--count 12]
"""
import argparse, socket, threading, time
from common import send_msg, recv_msgs


class Sender:
    def __init__(self, channel_port, ack_port, window, timeout, messages):
        self.N = window
        self.timeout = timeout
        self.messages = messages
        self.total = len(messages)
        self.send_base = 0        # oldest unACKed sequence number
        self.next_seq = 0         # next new sequence number to use
        self.acked = set()        # ACKed seqs inside the window
        self.send_time = {}       # per-packet timer: seq -> time last sent
        self.retransmissions = 0
        self.lock = threading.Lock()
        self.done = threading.Event()
        # ACK server must be listening before the receiver connects back
        self.ack_srv = socket.socket()
        self.ack_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.ack_srv.bind(("127.0.0.1", ack_port)); self.ack_srv.listen(1)
        self.chan = socket.create_connection(("127.0.0.1", channel_port))

    def _transmit(self, seq, retx=False):
        send_msg(self.chan, {"seq": seq, "data": self.messages[seq]})
        self.send_time[seq] = time.time()          # (re)start this packet's timer
        print(f"[SND] {'RETX' if retx else 'SEND'} seq {seq}")

    def _ack_listener(self):
        conn, _ = self.ack_srv.accept()
        for msg in recv_msgs(conn):
            seq = msg["ack"]
            with self.lock:
                if self.send_base <= seq < self.send_base + self.N and seq not in self.acked:
                    self.acked.add(seq)
                    self.send_time.pop(seq, None)  # stop timer
                    print(f"[SND] ACK  seq {seq}")
                    while self.send_base in self.acked:   # slide window
                        self.acked.discard(self.send_base)
                        self.send_base += 1
                    print(f"[SND] window now [{self.send_base}, {self.send_base + self.N - 1}]")
                    if self.send_base >= self.total:
                        self.done.set()
        conn.close()

    def _timer_thread(self):
        """Checks per-packet timers; retransmits ONLY the timed-out packet."""
        while not self.done.is_set():
            now = time.time()
            with self.lock:
                for seq, t in list(self.send_time.items()):
                    if now - t >= self.timeout:
                        print(f"[SND] TIMEOUT seq {seq}")
                        self.retransmissions += 1
                        self._transmit(seq, retx=True)
            time.sleep(0.05)

    def run(self):
        threading.Thread(target=self._ack_listener, daemon=True).start()
        threading.Thread(target=self._timer_thread, daemon=True).start()
        while not self.done.is_set():
            with self.lock:
                while self.next_seq < self.send_base + self.N and self.next_seq < self.total:
                    self._transmit(self.next_seq)
                    self.next_seq += 1
            time.sleep(0.02)
        send_msg(self.chan, {"type": "FIN"})
        print(f"[SND] all {self.total} packets ACKed; retransmissions = {self.retransmissions}")
        time.sleep(0.3); self.chan.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--channel-port", type=int, default=5000)
    p.add_argument("--ack-port", type=int, default=7000)
    p.add_argument("--window", type=int, default=4)
    p.add_argument("--timeout", type=float, default=1.0)
    p.add_argument("--count", type=int, default=12)
    a = p.parse_args()
    Sender(a.channel_port, a.ack_port, a.window, a.timeout,
           [f"msg{i}" for i in range(a.count)]).run()
