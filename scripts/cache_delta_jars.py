"""Cache Spindle's pinned Delta JVM jars for HTTP-proxy environments.

Print an export command on stdout. Default Spark setups should use Maven directly.
"""

from hashlib import sha256
from pathlib import Path
from shlex import quote
from urllib.request import urlopen

VERSION = "4.4.1"
BASE = "https://repo.maven.apache.org/maven2/io/delta"
JARS = {
    "delta-kernel-api": "19c93b5e6740bb3001d3deca0b8c3fa5470197c520ffa36ffa58df98e91ae459",
    "delta-kernel-defaults": "329995bbc9b2e5d74a9a7c9e968574c1e438bbb183aaf1b2c629a87ce8558fe2",
    "delta-kernel-unitycatalog": "4d92b9248f8a5f9b3043fea2bb7666f0db26f5491e279c30868280be35450368",
    "delta-spark_4.2_2.13": "2b1d2cd411bf0bbced64b96fe621f8ffce7bb6e394c8064ab783fc6edce449be",
    "delta-storage": "f585818d646cb3625b305270ec24f3e6f0b6ea63ed9bac1ae8f340f8faaeae8f",
}


def main():
    root = Path("tmp/jars").resolve()
    root.mkdir(parents=True, exist_ok=True)
    paths = []
    for artifact, digest in JARS.items():
        target = root / f"{artifact}.jar"
        if not target.is_file() or sha256(target.read_bytes()).hexdigest() != digest:
            url = f"{BASE}/{artifact}/{VERSION}/{artifact}-{VERSION}.jar"
            with urlopen(url, timeout=60) as stream:
                data = stream.read(20_000_001)
            if sha256(data).hexdigest() != digest:
                raise ValueError(f"Artifact checksum mismatch: {artifact}")
            part = target.with_suffix(".part")
            try:
                part.write_bytes(data)
                part.replace(target)
            finally:
                part.unlink(missing_ok=True)
        paths.append(str(target))
    print("export SPINDLE_DELTA_JARS=" + quote(",".join(paths)))


if __name__ == "__main__":
    main()
