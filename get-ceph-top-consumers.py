#!/usr/bin/env python3
"""Find the top disk consumers in Ceph (Cinder RBD pools and RGW/S3 buckets).

Ceph data is gathered by running commands on the ceph-mon leader via
``juju ssh [--model M] ceph-mon/leader 'sudo <cmd>'``. OpenStack enrichment
(``openstack volume show`` / ``openstack project show``) runs locally and is
only performed for the top X results per group, with project lookups cached.
"""

import argparse
import json
import shlex
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

GIB = 1024 ** 3


def eprint(*args, **kwargs):
    """Print to stderr so stdout stays clean for --format json."""
    print(*args, file=sys.stderr, **kwargs)
    sys.stderr.flush()


def to_gb(num_bytes):
    return round((num_bytes or 0) / GIB, 2)


def parallel_map(fn, items, workers):
    """Apply fn to items, preserving input order.

    Uses a thread pool for concurrent (I/O-bound) openstack calls. Falls back
    to a serial loop when workers <= 1 or there is nothing to parallelize.
    """
    items = list(items)
    if workers <= 1 or len(items) <= 1:
        return [fn(i) for i in items]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fn, items))


# --------------------------------------------------------------------------- #
# Command runners
# --------------------------------------------------------------------------- #
def run_ceph(cmd, model=None):
    """Run a command on the ceph-mon leader via juju ssh. Returns stdout str.

    The remote command is executed as 'sudo bash -c <cmd>' so that shell
    constructs (loops, pipes, command substitution) work under sudo -- 'sudo'
    cannot run shell builtins like 'for' directly. A non-zero exit is tolerated
    when stdout was produced (juju prints a benign 'Connection ... closed.'
    to stderr on teardown); it only raises when there is no output at all.
    """
    juju = ["juju", "ssh"]
    if model:
        juju += ["--model", model]
    # Pass the remote command as a single argument to 'sudo bash -c'.
    remote = "sudo bash -c " + shlex.quote(cmd)
    juju += ["ceph-mon/leader", remote]
    proc = subprocess.run(juju, capture_output=True, text=True)
    if proc.returncode != 0 and not proc.stdout.strip():
        raise RuntimeError(
            "ceph command failed (%s): %s" % (cmd, proc.stderr.strip())
        )
    return proc.stdout


def run_openstack(args):
    """Run a local openstack command with JSON output.

    Returns parsed JSON on success, or None on any failure (tolerant).
    """
    cmd = ["openstack"] + args + ["-f", "json"]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None


# --------------------------------------------------------------------------- #
# Project name cache
# --------------------------------------------------------------------------- #
class ProjectResolver:
    def __init__(self):
        self._cache = {}
        self._lock = threading.Lock()
        # Per-project locks so concurrent lookups of the same id hit the API
        # only once, while different ids still resolve in parallel.
        self._id_locks = {}

    def _id_lock(self, project_id):
        with self._lock:
            lock = self._id_locks.get(project_id)
            if lock is None:
                lock = threading.Lock()
                self._id_locks[project_id] = lock
            return lock

    def name(self, project_id):
        if not project_id:
            return "<unknown>"
        with self._lock:
            if project_id in self._cache:
                return self._cache[project_id]
        with self._id_lock(project_id):
            with self._lock:
                if project_id in self._cache:
                    return self._cache[project_id]
            data = run_openstack(["project", "show", project_id])
            name = data.get("name") if isinstance(data, dict) else None
            resolved = name or project_id
            with self._lock:
                self._cache[project_id] = resolved
            return resolved


# --------------------------------------------------------------------------- #
# Cinder / RBD
# --------------------------------------------------------------------------- #
def discover_cinder_pools(model=None):
    """Return pools whose name starts with 'cinder-ceph'."""
    out = run_ceph("ceph osd lspools", model=model)
    pools = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        # Format: "<id> <name>"
        parts = line.split(None, 1)
        name = parts[1].strip() if len(parts) == 2 else parts[0].strip()
        if name.startswith("cinder-ceph"):
            pools.append(name)
    return pools


def rank_pool_volumes(pool, top, model=None):
    """Return a list of dicts [{id, used_bytes}] sorted desc by used, top N.

    All measurement happens in a single remote SSH session: a bash loop over
    'rbd ls' runs 'rbd du' per image, isolating failures with '|| continue' so
    one unreadable image does not abort the pool. A bulk 'rbd du -p <pool>' is
    avoided for the same reason.
    """
    # Single remote SSH session: a bash loop over 'rbd ls' runs 'rbd du' per
    # image, printing one compact JSON object per line. Failures are skipped
    # so one unreadable image never aborts the pool. The script ends with
    # 'true' so a non-zero status from the last image does not make run_ceph
    # treat the whole (successful) run as a failure. Parsing happens locally.
    remote = (
        "for img in $(rbd ls -p {pool}); do "
        "out=$(rbd du -p {pool} \"$img\" --format json 2>/dev/null) || continue; "
        "printf '%s\\n' \"$out\" | tr -d '\\n'; echo; "
        "done; true"
    ).format(pool=pool)

    try:
        out = run_ceph(remote, model=model)
    except RuntimeError as exc:
        eprint("  ! measuring pool %s failed: %s" % (pool, exc))
        return []

    images = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            continue
        used = 0
        name = None
        for img in data.get("images", []):
            if img.get("snapshot"):
                continue
            name = img.get("name", name)
            used = img.get("used_size", 0) or 0
        if name is None:
            continue
        images.append({"id": name, "used_bytes": used})

    eprint("  measured %d images in %s" % (len(images), pool))
    images.sort(key=lambda i: i["used_bytes"] or 0, reverse=True)
    return images[:top]


def enrich_volume(rbd_name, resolver):
    """Return (display, project_name, attached_vm) for a cinder RBD image.

    RBD images are named 'volume-<uuid>'; OpenStack expects the bare <uuid>,
    so strip the 'volume-' prefix before looking the volume up.

    If the volume has a name, it is returned with attached_vm=False. Otherwise,
    if the volume is attached to a server, the server's name is returned with
    attached_vm=True so callers can label it accordingly.
    """
    vol_id = rbd_name[len("volume-"):] if rbd_name.startswith("volume-") \
        else rbd_name
    data = run_openstack(["volume", "show", vol_id])
    if not isinstance(data, dict):
        return "<unknown>", "<unknown>", False

    tenant_id = data.get("os-vol-tenant-attr:tenant_id")
    project = resolver.name(tenant_id)

    name = (data.get("name") or "").strip()
    if name:
        return name, project, False

    # No volume name: fall back to the attached server's name.
    server_id = None
    attachments = data.get("attachments") or []
    for att in attachments:
        if isinstance(att, dict) and att.get("server_id"):
            server_id = att["server_id"]
            break
    if server_id:
        server = run_openstack(["server", "show", server_id])
        if isinstance(server, dict) and server.get("name"):
            return server["name"], project, True

    return "<unnamed>", project, False


def gather_cinder(pools, top, resolver, model=None, workers=8):
    result = {}
    for pool in pools:
        eprint("Ranking pool %s ..." % pool)
        ranked = rank_pool_volumes(pool, top, model=model)
        eprint("  enriching top %d volumes (workers=%d)" % (len(ranked), workers))

        def build(item):
            name, project, attached_vm = enrich_volume(item["id"], resolver)
            return {
                "name": name,
                "attached_vm": attached_vm,
                "id": item["id"],
                "project": project,
                "used_bytes": item["used_bytes"],
                "used_gb": to_gb(item["used_bytes"]),
            }

        result[pool] = parallel_map(build, ranked, workers)
    return result


# --------------------------------------------------------------------------- #
# S3 / RGW
# --------------------------------------------------------------------------- #
def _bucket_size_actual(bucket):
    usage = bucket.get("usage") or {}
    main = usage.get("rgw.main") or {}
    return main.get("size_actual", 0) or 0


def _bucket_project_id(bucket):
    owner = bucket.get("owner") or ""
    if "$" in owner:
        return owner.split("$", 1)[0]
    if owner:
        return owner
    return bucket.get("tenant") or ""


def gather_s3(top, resolver, model=None, workers=8):
    eprint("Fetching radosgw bucket stats ...")
    out = run_ceph("radosgw-admin bucket stats", model=model)
    data = json.loads(out)
    if isinstance(data, dict):  # some versions wrap in an object
        data = data.get("buckets", [])
    data.sort(key=_bucket_size_actual, reverse=True)
    top_buckets = data[:top]
    eprint("  enriching top %d buckets (workers=%d)"
           % (len(top_buckets), workers))

    def build(bucket):
        size_actual = _bucket_size_actual(bucket)
        project = resolver.name(_bucket_project_id(bucket))
        return {
            "bucket": bucket.get("bucket"),
            "project": project,
            "size_actual_bytes": size_actual,
            "used_gb": to_gb(size_actual),
        }

    return parallel_map(build, top_buckets, workers)


# --------------------------------------------------------------------------- #
# Output
# --------------------------------------------------------------------------- #
def print_text(cinder, s3, top):
    for pool, entries in (cinder or {}).items():
        print("Pool: %s" % pool)
        print("Top %d consumers" % top)
        for e in entries:
            label = "Attached to VM" if e.get("attached_vm") else "Vol Name"
            print(
                "  %s: %s, Vol ID: %s, Project: %s, Disk Usage: %s GB"
                % (label, e["name"], e["id"], e["project"], e["used_gb"])
            )
        print()
    if s3 is not None:
        print("S3 radosgw buckets")
        print("Top %d consumers" % top)
        for e in s3:
            print(
                "  Bucket: %s, Project: %s, Disk Usage: %s GB"
                % (e["bucket"], e["project"], e["used_gb"])
            )
        print()


def print_json(cinder, s3):
    out = {}
    if cinder is not None:
        out["cinder"] = cinder
    if s3 is not None:
        out["s3"] = s3
    print(json.dumps(out, indent=2))


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Find top disk consumers in Ceph (Cinder RBD + RGW/S3)."
    )
    p.add_argument("--top", type=int, default=100,
                   help="Number of top consumers per group (default: 100).")
    p.add_argument("--model", default=None,
                   help="Optional juju model passed to 'juju ssh'.")
    p.add_argument("--format", choices=["text", "json"], default="text",
                   help="Output format (default: text).")
    p.add_argument("--workers", type=int, default=8,
                   help="Parallel openstack enrichment calls (default: 8; "
                        "use 1 to disable).")
    group = p.add_mutually_exclusive_group()
    group.add_argument("--s3-only", action="store_true",
                       help="Only report S3 buckets.")
    group.add_argument("--cinder-pool", default=None,
                       help="Restrict to a single cinder pool (cinder-only).")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    resolver = ProjectResolver()

    do_cinder = not args.s3_only
    do_s3 = not args.cinder_pool

    cinder = None
    s3 = None

    try:
        if do_cinder:
            if args.cinder_pool:
                pools = [args.cinder_pool]
            else:
                pools = discover_cinder_pools(model=args.model)
                eprint("Discovered cinder pools: %s"
                       % (", ".join(pools) or "<none>"))
            cinder = gather_cinder(pools, args.top, resolver,
                                   model=args.model, workers=args.workers)

        if do_s3:
            s3 = gather_s3(args.top, resolver,
                           model=args.model, workers=args.workers)
    except RuntimeError as exc:
        eprint("ERROR: %s" % exc)
        return 1

    if args.format == "json":
        print_json(cinder, s3)
    else:
        print_text(cinder, s3, args.top)
    return 0


if __name__ == "__main__":
    sys.exit(main())
