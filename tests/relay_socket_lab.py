"""Linux socket experiments for #29. Run with python3 tests/relay_socket_lab.py.

Use real UDP and separate owner processes in one network namespace. The driver
models ingress and return-path selection, including one deliberately stale path.
It serializes packets to control the order across each handoff.
"""
import argparse
import json
import multiprocessing as mp
import socket
from contextlib import ExitStack
from multiprocessing.reduction import recv_handle, send_handle
from select import select
from time import monotonic_ns, sleep


def udp():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))
    sock.settimeout(3)
    return sock


def worker(channel, games):
    flows = {}
    routes = {}
    channel.send("active")
    while True:
        operation, key, data = channel.recv()
        if operation == "stop":
            return
        if operation == "send":
            route, payload = data
            if key not in flows:
                flows[key] = udp()
                flows[key].connect(games[key[0]])
            routes[key] = route
            flows[key].send(payload)
            channel.send((monotonic_ns(), len(flows)))
        elif operation == "reply":
            payload = flows[key].recv(2048)
            channel.send((monotonic_ns(), routes[key], payload))
        elif operation == "release":
            sock = flows.pop(key)
            send_handle(channel, sock.fileno(), data)
            sock.close()
            channel.send("released")
        elif operation == "accept":
            flows[key] = socket.socket(fileno=recv_handle(channel))
            flows[key].settimeout(3)
            routes[key] = data
            channel.send("accepted")
        elif operation == "pending":
            channel.send(bool(select(list(flows.values()), [], [], 0)[0]))
        else:
            raise ValueError(operation)


class Owner:
    def __init__(self, games, cleanup):
        self.pipe, child = mp.Pipe()
        addresses = [game.getsockname() for game in games]
        self.process = mp.Process(target=worker, args=(child, addresses))
        self.process.start()
        child.close()
        cleanup.callback(self.close)
        self.expect("active")
        self.live = 0

    def receive(self):
        if not self.pipe.poll(5):
            raise TimeoutError("owner failed to respond")
        return self.pipe.recv()

    def expect(self, message):
        if self.receive() != message:
            raise RuntimeError(f"expected {message}")

    def call(self, operation, key=None, data=None):
        self.pipe.send((operation, key, data))
        return self.receive()

    def transfer(self, key, successor):
        # Only one reader is active. Wait for the old process to release its
        # copy before the new one can read queued game replies.
        self.pipe.send(("release", key, mp.current_process().pid))
        if not self.pipe.poll(5):
            raise TimeoutError("socket transfer stalled")
        with socket.socket(fileno=recv_handle(self.pipe)) as sock:
            self.expect("released")
            self.live -= 1
            successor.pipe.send(("accept", key, 1))
            send_handle(successor.pipe, sock.fileno(), successor.process.pid)
            successor.expect("accepted")
            successor.live += 1

    def close(self, kill=False):
        if self.pipe.closed:
            return
        try:
            if kill:
                self.process.kill()
            elif self.process.is_alive():
                self.pipe.send(("stop", None, None))
            self.process.join(3)
        finally:
            if self.process.is_alive():
                self.process.kill()
                self.process.join()
            self.pipe.close()


KEYS = [(world, client) for world in range(2) for client in range(6)]


class Trial:
    def __init__(self, strategy, cleanup):
        self.strategy = strategy
        self.cleanup = cleanup
        self.games = [cleanup.enter_context(udp()) for _ in range(2)]
        self.ingress = [cleanup.enter_context(udp()) for _ in range(2)]
        self.clients = [cleanup.enter_context(udp()) for _ in range(6)]
        self.owners = [Owner(self.games, cleanup) for _ in range(2)]
        self.peers = {key: set() for key in KEYS}
        self.records = {}
        self.pending = []
        self.last = {}
        self.longest = 0
        self.peak = 0

    def switch(self):
        begin = monotonic_ns()
        if self.strategy == "handoff":
            for key in KEYS:
                if key[1] < 3:
                    self.owners[0].transfer(key, self.owners[1])
            self.owners[0].close()
        elif self.strategy == "owner_crash":
            self.owners[0].close(kill=True)
            self.owners[0] = Owner(self.games, self.cleanup)
        return (monotonic_ns() - begin) / 1e6

    def request(self, key, seq):
        world, client = key
        home = int(client >= 3)
        front = home if seq < 19 or self.strategy == "retain" else 1
        owner = self.owners[front if self.strategy == "handoff" else home]
        payload = bytes([world, client, seq])
        record = dict(seq=seq, world=world, client=client, owner=owner.process.pid,
                      frontend=front, sent_ns=monotonic_ns())
        self.records[payload] = record
        source = self.clients[client]
        ingress = self.ingress[world]
        source.sendto(payload, ingress.getsockname())
        incoming, address = ingress.recvfrom(64)
        assert address == source.getsockname() and incoming == payload
        record["frontend_ns"] = monotonic_ns()
        record["upstream_ns"], owner.live = owner.call("send", key, (front, incoming))
        received, peer = self.games[world].recvfrom(64)
        assert received == payload
        record["game_ns"] = monotonic_ns()
        record["peer"] = peer
        self.peers[key].add(peer)
        self.pending.append((key, payload))

    def reply(self, key, payload, seq):
        world, client = key
        record = self.records[payload]
        record["game_reply_ns"] = monotonic_ns()
        self.games[world].sendto(payload, record["peer"])
        target = 1 if self.strategy == "handoff" and seq >= 19 else int(client >= 3)
        owner = self.owners[target]
        if self.strategy == "owner_crash" and record["owner"] != owner.process.pid:
            # If the ephemeral port was reused, a queued reply invalidates
            # this trial. Do not silently count it as a dropped packet.
            assert record["peer"] != self.records[bytes([world, client, seq])]["peer"]
            record["loss"] = "closed_owner"
            return
        at, route, reply = owner.call("reply", key)
        assert reply == payload
        record["reply_owner_ns"] = at
        if self.strategy == "stale_front":
            route = record["frontend"]
        if route == 0 and seq >= 19 and self.strategy != "retain":
            record["loss"] = "retired_front"
            return
        ingress = self.ingress[world]
        receiver = self.clients[client]
        ingress.sendto(reply, receiver.getsockname())
        arrived, source = receiver.recvfrom(64)
        assert arrived == payload and source == ingress.getsockname()
        at = monotonic_ns()
        record["received_ns"] = at
        self.longest = max(self.longest, at - self.last.get(key, at))
        self.last[key] = at

    def run(self, trace):
        for seq in range(40):
            if seq == 19:
                switch_ms = self.switch()
            for key in KEYS:
                self.request(key, seq)
            self.peak = max(self.peak, sum(owner.live for owner in self.owners))
            if seq == 18:
                continue
            for key, payload in self.pending:
                self.reply(key, payload, seq)
            self.pending.clear()
            sleep(.002)
        assert not select(self.games + self.clients + self.ingress, [], [], .05)[0]
        for owner in self.owners:
            if not owner.pipe.closed:
                assert not owner.call("pending")
        if trace:
            for record in self.records.values():
                print(json.dumps(dict(strategy=self.strategy, **record)), file=trace)
        changes = sum(len(peers) > 1 for peers in self.peers.values())
        delivered = sum("received_ns" in record for record in self.records.values())
        assert changes == (6 if self.strategy == "owner_crash" else 0)
        assert delivered == (474 if self.strategy in ("stale_front", "owner_crash") else 480)
        assert self.peak == 12
        print(f"{self.strategy} delivered={delivered}/480 peer_changes={changes} "
              f"max_interval_ms={self.longest / 1e6:.3f} switch_ms={switch_ms:.3f} "
              f"peak_game_sockets={self.peak}")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions to validate deliveries")
    mp.set_start_method("spawn")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=argparse.FileType("x"))
    args = parser.parse_args()
    for strategy in ["retain", "handoff", "persistent", "stale_front", "owner_crash"]:
        with ExitStack() as cleanup:
            Trial(strategy, cleanup).run(args.trace)
