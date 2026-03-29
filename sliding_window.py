#!/usr/bin/env python3
"""Sliding window protocol for reliable data transfer."""
import sys

class Sender:
    def __init__(self, window_size=4):
        self.window, self.base, self.next_seq = window_size, 0, 0
        self.buffer, self.acked = {}, set()
    def send(self, data):
        if self.next_seq < self.base + self.window:
            seq = self.next_seq; self.buffer[seq] = data; self.next_seq += 1
            return seq
        return None  # window full
    def ack(self, seq_num):
        self.acked.add(seq_num)
        while self.base in self.acked: self.acked.discard(self.base); self.base += 1
    def pending(self): return self.next_seq - self.base
    def can_send(self): return self.next_seq < self.base + self.window

class Receiver:
    def __init__(self, window_size=4):
        self.window, self.expected = window_size, 0
        self.buffer, self.delivered = {}, []
    def receive(self, seq_num, data):
        if seq_num < self.expected: return self.expected  # dup, ack expected
        if seq_num < self.expected + self.window:
            self.buffer[seq_num] = data
            while self.expected in self.buffer:
                self.delivered.append(self.buffer.pop(self.expected))
                self.expected += 1
            return self.expected
        return self.expected  # outside window

def main():
    if len(sys.argv) < 2: print("Usage: sliding_window.py <demo|test>"); return
    if sys.argv[1] == "test":
        s, r = Sender(4), Receiver(4)
        seqs = []
        for i in range(4): seqs.append(s.send(f"pkt{i}"))
        assert s.send("pkt4") is None  # window full
        assert s.pending() == 4
        # Deliver in order
        for seq in seqs:
            ack = r.receive(seq, s.buffer[seq]); s.ack(seq)
        assert r.delivered == ["pkt0","pkt1","pkt2","pkt3"]
        assert s.base == 4; assert s.can_send()
        # Out of order
        r2 = Receiver(4)
        r2.receive(1, "b"); assert r2.delivered == []  # gap at 0
        r2.receive(0, "a"); assert r2.delivered == ["a", "b"]
        # Duplicate
        ack = r2.receive(0, "a"); assert ack == 2  # already past
        print("All tests passed!")
    else:
        s, r = Sender(3), Receiver(3)
        for i in range(6):
            seq = s.send(f"data_{i}")
            if seq is not None:
                ack = r.receive(seq, s.buffer[seq]); s.ack(seq)
                print(f"Sent seq={seq}, ack={ack}")

if __name__ == "__main__": main()
