# ricart_agrawala.py
import threading, queue, time, random

class ProcessRA(threading.Thread):
    def __init__(self, pid, inboxes):
        super().__init__(daemon=True)
        self.pid = pid
        self.inboxes = inboxes  # dict pid->Queue
        self.N = len(inboxes)
        self.inbox = inboxes[pid]
        self.timestamp = 0
        self.requesting = False
        self.request_ts = None
        self.replies_needed = 0
        self.replies_cv = threading.Condition()
        self.deferred = set()
        self.running = True

    def send(self, dst, msg):
        self.inboxes[dst].put((msg, self.pid))

    def multicast(self, msg):
        for dst in self.inboxes:
            if dst != self.pid:
                self.send(dst, msg)

    def request_cs(self):
        with self.replies_cv:
            self.requesting = True
            self.timestamp += 1
            self.request_ts = (self.timestamp, self.pid)
            self.replies_needed = self.N - 1
            self.multicast(("REQUEST", self.request_ts))
            print(f"[P{self.pid}] REQUEST cs ts={self.request_ts}")
            # wait until replies_needed becomes 0
            while self.replies_needed > 0:
                self.replies_cv.wait()

    def release_cs(self):
        with self.replies_cv:
            self.requesting = False
            self.request_ts = None
            # send deferred replies
            for dst in list(self.deferred):
                self.send(dst, ("REPLY", None))
            if self.deferred:
                print(f"[P{self.pid}] sent deferred REPLYs to {self.deferred}")
            self.deferred.clear()

    def handle_message(self, msg, src):
        mtype, payload = msg
        # update local timestamp on message receive
        if mtype == "REQUEST":
            req_ts = payload
            # Lamport timestamp update
            self.timestamp = max(self.timestamp, req_ts[0]) + 1
            # decide whether to reply or defer
            def i_have_priority():
                # I have priority if I'm requesting and my request_ts < req_ts lexicographically
                return self.requesting and (self.request_ts < req_ts)
            if not self.requesting or req_ts < self.request_ts:
                # reply immediately
                self.send(src, ("REPLY", None))
            else:
                # defer
                self.deferred.add(src)
        elif mtype == "REPLY":
            # update timestamp
            self.timestamp += 1
            with self.replies_cv:
                self.replies_needed -= 1
                if self.replies_needed <= 0:
                    self.replies_cv.notify()

    def run(self):
        while self.running:
            try:
                (msg, src) = self.inbox.get(timeout=0.1)
            except queue.Empty:
                continue
            self.handle_message(msg, src)

def simulate_ra(n=3, rounds=3):
    inboxes = {i: queue.Queue() for i in range(n)}
    procs = [ProcessRA(i, inboxes) for i in range(n)]
    for p in procs: p.start()

    def worker(proc: ProcessRA):
        for _ in range(rounds):
            time.sleep(random.uniform(0.5, 1.5))
            proc.request_cs()
            print(f"[P{proc.pid}] >>> ENTER CS")
            time.sleep(random.uniform(0.2, 0.6))  # critical section
            print(f"[P{proc.pid}] <<< EXIT CS")
            proc.release_cs()
        proc.running = False

    workers = [threading.Thread(target=worker, args=(p,)) for p in procs]
    for w in workers: w.start()
    for w in workers: w.join()
    time.sleep(0.5)  # let threads drain
    for p in procs: p.running = False

if __name__ == "__main__":
    simulate_ra(n=4, rounds=3)




# token_ring.py
import threading, queue, time, random

class TokenRingProcess(threading.Thread):
    def __init__(self, pid, inboxes, next_pid):
        super().__init__(daemon=True)
        self.pid = pid
        self.inbox = inboxes[pid]
        self.inboxes = inboxes
        self.next_pid = next_pid
        self.want_cs = False
        self.running = True

    def send_token(self, dst):
        self.inboxes[dst].put(("TOKEN", self.pid))

    def run(self):
        while self.running:
            try:
                msg, src = self.inbox.get(timeout=0.2)
            except Exception:
                continue
            if msg == "TOKEN":
                # optionally enter CS if wanted
                if self.want_cs:
                    print(f"[P{self.pid}] >>> ENTER CS (has token)")
                    time.sleep(random.uniform(0.1,0.4))
                    print(f"[P{self.pid}] <<< EXIT CS (releasing token)")
                    self.want_cs = False
                # forward token
                time.sleep(0.05)  # simulate send delay
                self.send_token(self.next_pid)

def simulate_token_ring(n=4, rounds=3):
    inboxes = {i: queue.Queue() for i in range(n)}
    procs = []
    for i in range(n):
        next_pid = (i+1) % n
        p = TokenRingProcess(i, inboxes, next_pid)
        procs.append(p)
        p.start()

    # place token with process 0 initially
    inboxes[0].put(("TOKEN", -1))

    # driver: ask random procs to want CS several times
    for _ in range(rounds * n):
        pid = random.randrange(n)
        procs[pid].want_cs = True
        time.sleep(random.uniform(0.1, 0.6))

    time.sleep(2)
    for p in procs: p.running = False

if __name__ == "__main__":
    simulate_token_ring(n=5, rounds=4)











# centralized_coordinator.py
import threading, queue, time, random
from collections import deque

class Coordinator(threading.Thread):
    def __init__(self, inboxes):
        super().__init__(daemon=True)
        self.inboxes = inboxes  # includes coordinator's inbox at key 'C'
        self.inbox = inboxes['C']
        self.locked = False
        self.queue = deque()
        self.running = True

    def run(self):
        while self.running:
            try:
                (msg, src) = self.inbox.get(timeout=0.2)
            except queue.Empty:
                continue
            typ = msg[0]
            if typ == "REQUEST":
                print(f"[COORD] got REQUEST from P{src}")
                if not self.locked:
                    self.locked = True
                    self.inboxes[src].put(("GRANT", 'C'))
                    print(f"[COORD] sent GRANT to P{src}")
                else:
                    self.queue.append(src)
                    print(f"[COORD] queued P{src}")
            elif typ == "RELEASE":
                print(f"[COORD] got RELEASE from P{src}")
                if self.queue:
                    nxt = self.queue.popleft()
                    self.inboxes[nxt].put(("GRANT", 'C'))
                    print(f"[COORD] sent GRANT to P{nxt}")
                else:
                    self.locked = False

class ProcessCentral(threading.Thread):
    def __init__(self, pid, inboxes):
        super().__init__(daemon=True)
        self.pid = pid
        self.inbox = inboxes[pid]
        self.inboxes = inboxes
        self.running = True

    def request_cs(self):
        self.inboxes['C'].put(("REQUEST", self.pid))

    def release_cs(self):
        self.inboxes['C'].put(("RELEASE", self.pid))

    def run(self):
        while self.running:
            try:
                (msg, src) = self.inbox.get(timeout=0.2)
            except queue.Empty:
                continue
            if msg[0] == "GRANT":
                print(f"[P{self.pid}] >>> ENTER CS (GRANT received)")
                time.sleep(random.uniform(0.2, 0.6))
                print(f"[P{self.pid}] <<< EXIT CS (sending RELEASE)")
                self.release_cs()

def simulate_central(n=4, rounds=3):
    inboxes = {i: queue.Queue() for i in range(n)}
    inboxes['C'] = queue.Queue()  # coordinator inbox
    coord = Coordinator(inboxes)
    coord.start()
    procs = [ProcessCentral(i, inboxes) for i in range(n)]
    for p in procs: p.start()

    # driver: processes request CS randomly
    for _ in range(rounds * n):
        pid = random.randrange(n)
        print(f"[DRIVER] P{pid} REQUESTing CS")
        procs[pid].request_cs()
        time.sleep(random.uniform(0.2, 0.7))

    time.sleep(2)
    coord.running = False
    for p in procs: p.running = False

if __name__ == "__main__":
    simulate_central(n=5, rounds=3)
