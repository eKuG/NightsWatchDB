"""Helper of scripts/bucket-check.sh: talks to an Azurite emulator with SharedKey
requests. Python standard library only. The account key comes from the
environment variable AZ_KEY and is never written anywhere.

  bucket-check.py create HOST:PORT ACCOUNT CONTAINER
      creates the container (it may already exist).
  bucket-check.py inspect HOST:PORT ACCOUNT CONTAINER PREFIX
      prints `newest=<manifest version> writer=<writer> parts=<n> files=<n>`
      and exits 1, printing the differences, unless every part the newest
      manifest names has every file at the recorded size and nothing else is
      under parts/.
"""
import base64, hashlib, hmac, http.client, json, os, sys
import urllib.parse
import xml.etree.ElementTree as ET
from email.utils import formatdate

VERSION = "2026-10-06"


def request(host, account, method, path, query=None):
    """One signed request without a body; returns (status, body)."""
    query = query or {}
    date = formatdate(usegmt=True)
    key = base64.b64decode(os.environ["AZ_KEY"])
    resource = f"/{account}{path}"
    for k in sorted(query):
        resource += f"\n{k.lower()}:{query[k]}"
    string_to_sign = (
        f"{method}\n" + "\n" * 11 + f"x-ms-date:{date}\nx-ms-version:{VERSION}\n" + resource
    )
    sig = base64.b64encode(
        hmac.new(key, string_to_sign.encode(), hashlib.sha256).digest()
    ).decode()
    headers = {
        "x-ms-date": date,
        "x-ms-version": VERSION,
        "Authorization": f"SharedKey {account}:{sig}",
    }
    if method == "PUT":
        headers["Content-Length"] = "0"
    url = path + ("?" + urllib.parse.urlencode(query, quote_via=urllib.parse.quote) if query else "")
    conn = http.client.HTTPConnection(host, timeout=30)
    conn.request(method, url, headers=headers)
    r = conn.getresponse()
    return r.status, r.read()


def list_blobs(host, account, container, prefix):
    """Every blob name and size under prefix."""
    out, marker = {}, ""
    while True:
        q = {"restype": "container", "comp": "list", "prefix": prefix}
        if marker:
            q["marker"] = marker
        status, body = request(host, account, "GET", f"/{account}/{container}", q)
        if status != 200:
            sys.exit(f"listing {prefix} failed: {status} {body[:200]!r}")
        root = ET.fromstring(body)
        for b in root.iter("Blob"):
            out[b.findtext("Name")] = int(b.find("Properties").findtext("Content-Length"))
        marker = root.findtext("NextMarker") or ""
        if not marker:
            return out


def main():
    cmd, host, account, container = sys.argv[1:5]
    prefix = sys.argv[5] + "/" if len(sys.argv) > 5 else ""
    if cmd == "create":
        status, body = request(host, account, "PUT", f"/{account}/{container}", {"restype": "container"})
        print("create container", container, "->", status)
        sys.exit(0 if status in (201, 409) else 1)
    manifests = list_blobs(host, account, container, prefix + "manifest/")
    if not manifests:
        sys.exit("the bucket holds no manifest")
    newest = max(manifests)
    status, body = request(host, account, "GET", f"/{account}/{container}/{newest}")
    if status != 200:
        sys.exit(f"reading {newest} failed: {status}")
    # A manifest file is the JSON line and then a checksum line; the first line is all that is read here.
    state = json.loads(body.split(b"\n", 1)[0])
    want = {}
    for part in state["parts"]:
        for name, size in part["files"].items():
            want[f"{prefix}parts/{part['part_id']:020d}/{name}"] = size
    have = list_blobs(host, account, container, prefix + "parts/")
    bad = []
    for key, size in sorted(want.items()):
        if key not in have:
            bad.append(f"missing: {key}")
        elif have[key] != size:
            bad.append(f"size of {key}: {have[key]}, the manifest says {size}")
    bad += [f"not in the manifest: {k}" for k in sorted(have) if k not in want]
    print(f"newest={state['version']} writer={state.get('writer')} parts={len(state['parts'])} files={len(want)}")
    for line in bad:
        print(line, file=sys.stderr)
    sys.exit(1 if bad else 0)


main()
