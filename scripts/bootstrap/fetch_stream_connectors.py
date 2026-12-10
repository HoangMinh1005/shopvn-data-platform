"""Fetch the Spark 3.5.9 Kafka connector and required JARs with Maven-published checksums."""

import hashlib
import json
import urllib.error
import urllib.request
from pathlib import Path

JARS = (
    ("org.apache.spark", "spark-sql-kafka-0-10_2.12", "3.5.9"),
    ("org.apache.spark", "spark-token-provider-kafka-0-10_2.12", "3.5.9"),
    ("org.apache.kafka", "kafka-clients", "3.4.1"),
    ("org.apache.commons", "commons-pool2", "2.11.1"),
)


def fetch():
    out = Path("runtime/streaming-connectors")
    out.mkdir(parents=True, exist_ok=True)
    checksums = {}
    for group, artifact, version in JARS:
        name = f"{artifact}-{version}.jar"
        url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{artifact}/{version}/{name}"
        dest = out / name
        for algorithm in ("sha512", "sha256", "sha1"):
            try:
                with urllib.request.urlopen(url + "." + algorithm, timeout=15) as response:
                    expected = response.read(1024).decode().split()[0]
                break
            except urllib.error.HTTPError as error:
                if error.code != 404 or algorithm == "sha1":
                    raise

        def digest(path, method):
            with path.open("rb") as stream:
                return hashlib.file_digest(stream, method).hexdigest()

        if not dest.exists() or digest(dest, algorithm) != expected:
            tmp = dest.with_suffix(".partial")
            with urllib.request.urlopen(url, timeout=45) as response, tmp.open("wb") as stream:
                while block := response.read(256 * 1024):
                    stream.write(block)
            if digest(tmp, algorithm) != expected:
                raise ValueError(f"Checksum mismatch: {name}")
            tmp.replace(dest)
        checksums[name] = digest(dest, "sha256")
    (out / "checksums.json").write_text(json.dumps(checksums, indent=2), encoding="utf-8")
    print("Verified Kafka connector artifacts: " + ", ".join(checksums))


if __name__ == "__main__":
    fetch()
