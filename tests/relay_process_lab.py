"""Isolated process rollout for #29. Each frontend owns two real UDP listeners.

The driver supplies the controller grants and chooses the UDP destinations. This
is a Linux process experiment, not a K3s Service or a production controller.
"""
import argparse
import json
import multiprocessing as mp
import socket
import ssl
import subprocess
from contextlib import ExitStack
from pathlib import Path
from select import select
from tempfile import TemporaryDirectory
from time import monotonic_ns

from relay_socket_lab import KEYS, Owner, udp


def credentials(root, name):
    """Create a distinct short-lived certificate for each lab process."""
    path = root / name
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
        "-nodes", "-days", "1", "-subj", f"/CN={name}", "-addext", f"subjectAltName=DNS:{name}",
        "-keyout", str(path.with_suffix(".key")), "-out", str(path.with_suffix(".crt")),
    ], check=True, stderr=subprocess.DEVNULL)
    return ssl.PEM_cert_to_DER_cert(path.with_suffix(".crt").read_text())


def context(root, name, trusted, server=False):
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
    tls.verify_mode = ssl.CERT_REQUIRED
    tls.load_cert_chain(root / f"{name}.crt", root / f"{name}.key")
    for peer in trusted:
        tls.load_verify_locations(root / f"{peer}.crt")
    return tls


def exchange(stream, message):
    stream.write(json.dumps(message).encode() + b"\n")
    return receive(stream)


def receive(stream):
    line = stream.readline(4096)
    if not line.endswith(b"\n"):
        raise ValueError("missing or oversized lab frame")
    return json.loads(line)


def owner(pipe, root, pins, games, clients, expiry):
    with ExitStack() as stack:
        listener = stack.enter_context(socket.create_server(("127.0.0.1", 0)))
        listener.settimeout(3)
        tls = context(root, "owner", pins, server=True)
        links, routes, sockets, seqs = {}, {}, {}, {}
        pipe.send(listener.getsockname())
        while True:
            op, identity, data = pipe.recv()
            if op == "stop":
                return
            if op == "accept":
                conn, _ = listener.accept()
                conn.settimeout(3)
                peer = stack.enter_context(tls.wrap_socket(conn, server_side=True))
                if pins[identity] != peer.getpeercert(binary_form=True):
                    raise ValueError("unexpected frontend certificate")
                links[identity] = stack.enter_context(peer.makefile("rwb", buffering=0))
                pipe.send("linked")
            elif op == "grant":
                key, epoch = data
                if key in routes and epoch <= routes[key][1]:
                    raise ValueError("stale grant")
                routes[key] = identity, epoch
                pipe.send("granted")
            elif op == "send":
                stream = links[identity]
                world, client, epoch, seq, source, payload = receive(stream)
                key = world, client
                valid = (
                    0 <= world < len(games) and 0 <= client < len(clients)
                    and monotonic_ns() < expiry
                    and routes.get(key) == (identity, epoch)
                    and tuple(source) == clients[client]
                    and seq > seqs.get(key, -1)
                )
                if valid:
                    if key not in sockets:
                        sockets[key] = stack.enter_context(udp())
                        sockets[key].connect(games[world])
                    sockets[key].send(bytes.fromhex(payload))
                    seqs[key] = seq
                stream.write(json.dumps(valid).encode() + b"\n")
                pipe.send(valid)
            elif op == "reply":
                key = data
                if monotonic_ns() >= expiry:
                    pipe.send(False)
                    continue
                current, epoch = routes[key]
                payload = sockets[key].recv(2048)
                if monotonic_ns() >= expiry:
                    pipe.send(False)
                    continue
                world, client = key
                pipe.send(exchange(links[current], [world, epoch, clients[client], payload.hex()]))
            elif op == "expire":
                # Simulate a missed renewal without waiting for the real
                # deadline. A queued reply must also lose its authority.
                expiry = monotonic_ns()
                pipe.send("expired")
            else:
                raise ValueError(op)


def frontend(pipe, root, name, target, expiry):
    with ExitStack() as stack:
        listeners = [stack.enter_context(udp()) for _ in range(2)]
        tls = context(root, name, ["owner"])
        conn = socket.create_connection(target, timeout=3)
        peer = stack.enter_context(tls.wrap_socket(conn, server_hostname="owner"))
        stream = stack.enter_context(peer.makefile("rwb", buffering=0))
        pipe.send([sock.getsockname() for sock in listeners])
        while True:
            op, world, data = pipe.recv()
            if op == "stop":
                return
            if op == "send":
                client, epoch, seq = data
                payload, source = listeners[world].recvfrom(2048)
                valid = exchange(stream, [world, client, epoch, seq, source, payload.hex()])
                pipe.send(valid)
            elif op == "reply":
                route, epoch, destination, payload = receive(stream)
                valid = route == world and epoch == data and monotonic_ns() < expiry
                if valid:
                    listeners[world].sendto(bytes.fromhex(payload), tuple(destination))
                stream.write(json.dumps(valid).encode() + b"\n")
                pipe.send(valid)
            elif op == "expire":
                expiry = monotonic_ns()
                pipe.send("expired")
            else:
                raise ValueError(op)


class Process(Owner):
    def __init__(self, target, cleanup, *args):
        self.pipe, child = mp.Pipe()
        self.process = mp.Process(target=target, args=(child, *args))
        self.process.start()
        child.close()
        cleanup.callback(self.close)


def start_front(cleanup, backend, root, name, target, expiry):
    front = Process(frontend, cleanup, root, name, target, expiry)
    backend.pipe.send(("accept", name, None))
    backend.expect("linked")
    front.listeners = front.receive()
    return front


def send(backend, front, name, world, client, epoch, seq):
    front.pipe.send(("send", world, (client, epoch, seq)))
    result = backend.call("send", name)
    assert front.receive() == result
    return result


def run(cleanup, trace):
    root = Path(cleanup.enter_context(TemporaryDirectory()))
    credentials(root, "owner")
    pins = {name: credentials(root, name) for name in ("first", "steady", "replacement", "reverse")}
    games = [cleanup.enter_context(udp()) for _ in range(2)]
    clients = [cleanup.enter_context(udp()) for _ in range(6)]
    expiry = monotonic_ns() + 10_000_000_000
    backend = Process(owner, cleanup, root, pins, [g.getsockname() for g in games],
                      [c.getsockname() for c in clients], expiry)
    address = backend.receive()
    fronts = {}
    grants = {}
    peers, last, pending = {}, {}, []
    delivered = rejected = longest = 0
    for seq in range(40):
        if seq in (0, 19, 30):
            new = {0: "first", 19: "replacement", 30: "reverse"}[seq]
            for name in ([new, "steady"] if seq == 0 else [new]):
                fronts[name] = start_front(cleanup, backend, root, name, address, expiry)
            for key in KEYS:
                if seq and key[1] >= 3:
                    continue
                name = new if key[1] < 3 else "steady"
                epoch = 1 if not seq else grants[key][1] + 1
                assert backend.call("grant", name, (key, epoch)) == "granted"
                if seq:
                    old, prior = grants[key]
                    world, client = key
                    clients[client].sendto(b"late", fronts[old].listeners[world])
                    assert not send(backend, fronts[old], old, world, client, epoch, seq)
                    clients[client].sendto(b"late", fronts[name].listeners[world])
                    assert not send(backend, fronts[name], name, world, client, prior, seq)
                    rejected += 1
                grants[key] = name, epoch
            if seq:
                fronts["first" if seq == 19 else "replacement"].close()
        for key in KEYS:
            world, client = key
            name, epoch = grants[key]
            front = fronts[name]
            payload = bytes([world, client, seq])
            sent = monotonic_ns()
            clients[client].sendto(payload, front.listeners[world])
            assert send(backend, front, name, world, client, epoch, seq)
            received, peer = games[world].recvfrom(2048)
            game_received = monotonic_ns()
            assert received == payload and peers.setdefault(key, peer) == peer
            games[world].sendto(received, peer)
            pending.append((key, payload, sent, game_received, name))
        if seq in (18, 29):
            continue
        for key, payload, sent, game_received, ingress in pending:
            world, client = key
            name, epoch = grants[key]
            front = fronts[name]
            front.pipe.send(("reply", world, epoch))
            assert backend.call("reply", name, key)
            assert front.receive()
            received, source = clients[client].recvfrom(2048)
            assert received == payload and source == front.listeners[world]
            now = monotonic_ns()
            if trace:
                print(json.dumps(dict(
                    world=world, client=client, sequence=payload[2], sent_ns=sent,
                    game_received_ns=game_received, received_ns=now,
                    owner=backend.process.pid, peer=peers[key], ingress=ingress,
                    reply_frontend=name, epoch=epoch, reply_source=source,
                )), file=trace)
            longest = max(longest, now - last.get(key, now))
            last[key] = now
            delivered += 1
        pending.clear()
    assert delivered == 480 and rejected == 12 and len(peers) == 12
    assert len(set(peers.values())) == 12
    name, epoch = grants[0, 0]
    front = fronts[name]
    clients[0].sendto(b"duplicate", front.listeners[0])
    assert not send(backend, front, name, 0, 0, epoch, 39)
    clients[1].sendto(b"wrong source", front.listeners[0])
    assert not send(backend, front, name, 0, 0, epoch, 40)
    # With the owner still authorized, expire just the steady frontend.
    steady, steady_epoch = grants[0, 3]
    clients[3].sendto(b"expired frontend", fronts[steady].listeners[0])
    assert send(backend, fronts[steady], steady, 0, 3, steady_epoch, 40)
    packet, peer = games[0].recvfrom(2048)
    games[0].sendto(packet, peer)
    assert fronts[steady].call("expire") == "expired"
    fronts[steady].pipe.send(("reply", 0, steady_epoch))
    assert not backend.call("reply", steady, (0, 3))
    assert not fronts[steady].receive()
    clients[0].sendto(b"queued", front.listeners[0])
    assert send(backend, front, name, 0, 0, epoch, 40)
    packet, peer = games[0].recvfrom(2048)
    assert packet == b"queued"
    games[0].sendto(packet, peer)
    assert backend.call("expire") == "expired"
    clients[0].sendto(b"expired", front.listeners[0])
    assert not send(backend, front, name, 0, 0, epoch, 41)
    assert not backend.call("reply", None, (0, 0))
    assert not select(games + clients, [], [], 0.05)[0]
    print(f"process_rollout delivered={delivered}/480 peers={len(peers)} "
          f"rejected_old={rejected} longest_gap_ms={longest / 1e6:.3f}")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions to validate deliveries")
    mp.set_start_method("spawn")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=argparse.FileType("x"))
    args = parser.parse_args()
    with ExitStack() as cleanup:
        if args.trace:
            cleanup.callback(args.trace.close)
        run(cleanup, args.trace)
