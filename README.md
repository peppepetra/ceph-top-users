# top-ceph-consumers

Find the top disk consumers in Ceph across Cinder RBD pools and RGW/S3 buckets,
enriched with OpenStack volume and project names.

## How it works

- **Ceph data** is gathered by running commands on the mon leader via:
  ```
  juju ssh [--model MODEL] ceph-mon/leader 'sudo <cmd>'
  ```
  (`ceph osd lspools`, `rbd du <pool> --format json`, `radosgw-admin bucket stats`)
- **OpenStack enrichment** (`openstack volume show`, `openstack project show`)
  runs **locally**, and only for the top X results per group. Project lookups
  are cached.

## Requirements

Run from a host that has both configured:

- `juju` — able to reach `ceph-mon/leader` (correct model/controller in context,
  or pass `--model`).
- `openstack` — authenticated against the matching OpenStack cloud
  (i.e. sourced credentials / clouds.yaml).
- Python 3 (standard library only).

## Usage

```
./get-ceph-top-consumers.py [--top N] [--model MODEL]
                            [--s3-only | --cinder-pool POOL]
                            [--format text|json]
```

| Option            | Description                                              |
|-------------------|----------------------------------------------------------|
| `--top N`         | Top consumers per group (default: 100).                  |
| `--model MODEL`   | Optional juju model passed to `juju ssh`.                |
| `--cinder-pool P` | Restrict to a single cinder pool (implies cinder-only).  |
| `--s3-only`       | Only report S3 buckets.                                  |
| `--format`        | `text` (default) or `json`.                              |
| `--workers N`     | Parallel `openstack` enrichment calls (default: 8; `1` disables). |

`--s3-only` and `--cinder-pool` are mutually exclusive.

Cinder pools are auto-detected from `ceph osd lspools` (names starting with
`cinder-ceph`, e.g. `cinder-ceph`, `cinder-ceph-hdd`).

Ranking uses actual disk usage: RBD `USED` (`used_size`) for volumes and
`usage["rgw.main"]["size_actual"]` for buckets.

## Examples

Top 100 across all cinder pools and S3:
```
./get-ceph-top-consumers.py --top 100
```

Only S3 buckets, top 20, as JSON:
```
./get-ceph-top-consumers.py --s3-only --top 20 --format json
```

A single cinder pool:
```
./get-ceph-top-consumers.py --cinder-pool cinder-ceph-hdd --top 50
```

Against a named model:
```
./get-ceph-top-consumers.py --model openstack --top 100
```

## Output

Progress/status messages go to **stderr**, so `--format json` produces clean
JSON on stdout.

### Text
```
Pool: cinder-ceph
Top 100 consumers
  Vol Name: pvc-653f..., Vol ID: ff28f763-..., Project: k8s-cos-ps7_project, Disk Usage: 0.03 GB
  ...

S3 radosgw buckets
Top 100 consumers
  Bucket: autopkgtest-..., Project: objstor-prod-autopkgtest-ps7_project, Disk Usage: 0.0 GB
  ...
```

### JSON
```json
{
  "cinder": {
    "cinder-ceph": [
      {"name": "...", "id": "...", "project": "...",
       "used_bytes": 0, "used_gb": 0.0}
    ]
  },
  "s3": [
    {"bucket": "...", "project": "...",
     "size_actual_bytes": 0, "used_gb": 0.0}
  ]
}
```

## Notes

- The enrichment step (`openstack volume show` / `project show`) runs the top X
  lookups concurrently via a thread pool (`--workers`, default 8), which
  dominates wall-clock time. Project lookups are cached and de-duplicated so a
  given project id is fetched only once even under concurrency. Use
  `--workers 1` to run serially.

- Volume usage is measured in a single remote SSH session per pool: a bash
  loop over `rbd ls -p <pool>` runs `rbd du -p <pool> <image> --format json`
  for each image, isolating failures with `|| continue` so one unreadable
  image never aborts the pool. A bulk `rbd du -p <pool>` is intentionally
  avoided for the same reason. JSON is parsed locally.
- Volumes or projects that fail to resolve in OpenStack are reported as
  `<unknown>` (or the raw id) rather than aborting the run.
- Volume enrichment strips the `volume-` prefix from the RBD image name to get
  the Cinder UUID. If the volume has no name but is attached to a server, the
  server is resolved via `openstack server show <server_id>` and the line is
  labelled `Attached to VM: <server_name>` instead of `Vol Name:`.
- The S3 project id is derived from the bucket `owner` (the part before `$`),
  falling back to the `tenant` field.
