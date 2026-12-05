"""Selective Repeat receiver (server socket).
Usage: python receiver.py [--port 6000] [--ack-port 7000] [--window 4]
"""
import argparse, socket, threading, time
from common import send_msg, recv_msgs


class Receiver:
    def __init__(self, port, ack_host, ack_port, window):
        self.N = window
        self.rcv_base = 0          # lowest sequence number not yet delivered
        self.buffer = {}           # out-of-order packets: seq -> data
        self.delivered = []        # data handed to the "application", in order
        self.ack_host, self.ack_port = ack_host, ack_port
        self.ack_sock = None
        self.lock = threading.Lock()
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", port))
        self.server.listen(1)

    def _connect_ack_channel(self):
        """ACKs go directly to the sender (bypassing the channel)."""
        for _ in range(50):
            try:
                self.ack_sock = socket.create_connection((self.ack_host, self.ack_port))
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("cannot reach sender ACK port")

    def _send_ack(self, seq):
        send_msg(self.ack_sock, {"ack": seq})
        print(f"[RCV] sent ACK {seq}")

    def process_packet(self, seq, data):
        """Core SR receiver logic (from Assignment II)."""
        with self.lock:
            if self.rcv_base <= seq < self.rcv_base + self.N:
                # Case 1: inside the receive window -> ACK, buffer, slide
                self._send_ack(seq)
                if seq not in self.buffer:
                    self.buffer[seq] = data
                while self.rcv_base in self.buffer:
                    item = self.buffer.pop(self.rcv_base)
                    self.delivered.append(item)
                    print(f"[RCV] delivered seq {self.rcv_base} -> '{item}'")
                    self.rcv_base += 1
            elif self.rcv_base - self.N <= seq < self.rcv_base:
                # Case 2: already delivered, ACK was lost -> re-ACK
                print(f"[RCV] duplicate {seq}, re-ACK")
                self._send_ack(seq)
            else:
                print(f"[RCV] seq {seq} outside window, ignored")

    def run(self):
        print(f"[RCV] listening, window={self.N}")
        conn, _ = self.server.accept()
        self._connect_ack_channel()
        for msg in recv_msgs(conn):
            if msg.get("type") == "FIN":
                print("[RCV] FIN received")
                break
            self.process_packet(msg["seq"], msg["data"])
        print(f"[RCV] done. Delivered {len(self.delivered)} packets: {self.delivered}")
        conn.close(); self.ack_sock.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=6000)
    p.add_argument("--ack-port", type=int, default=7000)
    p.add_argument("--window", type=int, default=4)
    a = p.parse_args()
    Receiver(a.port, "127.0.0.1", a.ack_port, a.window).run()
