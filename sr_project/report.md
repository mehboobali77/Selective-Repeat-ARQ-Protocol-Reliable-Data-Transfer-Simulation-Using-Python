# Assignment IV – Full Selective Repeat Implementation

**Video (1 min):** <paste YouTube/Drive link here>

## 1. Architecture
Sender --TCP--> Channel --TCP--> Receiver, and Receiver --TCP (ACK stream)--> Sender directly.
Messages are newline-delimited JSON (`{"seq":n,"data":"..."}`, `{"ack":n}`, `{"type":"FIN"}`), which gives clear
message boundaries on a TCP byte stream. The channel is only on the forward path, so only data packets are lost/delayed,
as specified. Sequence numbers are unbounded (no wrap-around), which keeps window logic simple.

## 2. Receiver (receiver.py)
`process_packet(seq, data)` is the Assignment II logic inside a server socket loop, state: `rcv_base`, `buffer`, window N.
- seq in [rcv_base, rcv_base+N-1]: send ACK, buffer it, then deliver in order while `rcv_base` is buffered and slide `rcv_base`.
- seq in [rcv_base-N, rcv_base-1]: already delivered (our ACK was probably lost) -> **re-ACK**; without this the sender would retransmit forever.
- otherwise: ignore.

## 3. Unreliable Channel (channel.py)
Two sockets: one accepts the sender, one connects to the receiver. For each packet: drop with probability `loss`;
otherwise forward after a random delay in [0, max_delay] using `threading.Timer`. Independent delays cause **reordering**,
which exercises the receiver buffer. FIN is never dropped and is sent after pending delayed packets, so termination is deterministic.

## 4. Sender (sender.py)
State: `send_base`, `next_seq`, window N, set `acked`, and per-packet send times.
- Sends new packets while `next_seq < send_base + N`.
- ACK thread marks the packet acked, stops its timer, and slides `send_base` over consecutive acked packets.
- **Timer:** SR needs one logical timer per packet. A timer thread checks all outstanding send timestamps every 50 ms and
  retransmits **only** the timed-out packet (not the whole window, unlike Go-Back-N). Timeout (default 1 s) must exceed max channel delay + RTT.
- A lock protects shared state among the main, ACK and timer threads.

## 5. Results
With N=4, loss=30%, delay<=0.5 s, 12 packets: all 12 delivered in order, 11 channel drops, 11 retransmissions
(one retransmission per loss, showing selective retransmission). Final sender state and receiver output match.

## 6. Design choices / limitations
TCP is used as the "stream" per the spec, though it is itself reliable; loss is simulated at the application level by the channel.
Per-packet timers via a polling thread are simpler than N `Timer` objects and cheap at this scale. Not covered: sequence wrap-around
(needs N <= seq_space/2), ACK loss (ACK path bypasses the channel), and adaptive timeout.
