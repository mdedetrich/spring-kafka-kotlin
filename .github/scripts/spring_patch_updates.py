#!/usr/bin/env python3
"""Bump every spring-kafka-vXY / spring-boot-vXY catalog pin to its latest patch release.

Dependabot can't do this for us: it models each Maven artifact (group:artifact) as a single dependency
with a single current version, but gradle/libs.versions.toml pins spring-kafka, spring-boot-* and
spring-aop once per supported spring-kafka minor line (9 different versions of the same artifact).
Dependabot reads the first occurrence as "the" version (an EOL line already on its latest patch), so
patch-only ignore rules leave every other line silently stale -- see CLAUDE.md's "Dependabot" section.

For each version axis XY this script:
- sets spring-kafka-vXY to the latest stable patch on the same major.minor line,
- sets spring-boot-vXY to the latest stable patch on the same major.minor line,
- sets spring-aop-vXY to the spring-context version that spring-kafka release's own POM depends on
  (never just "latest spring-aop patch" -- spring-aop must match the Framework release spring-kafka
  was built against),
- updates the spring-kafka version column of README.md's module matrix to match.

Only the Python standard library is used. Writes a Markdown summary of the changes to the path given
by --summary (if any) and prints it to stdout; exits 0 whether or not anything changed.
"""

from __future__ import annotations

import argparse
import re
import sys
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

MAVEN_CENTRAL = "https://repo1.maven.org/maven2"
USER_AGENT = "spring-kafka-kotlin-patch-updates"
STABLE = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
POM_NS = {"m": "http://maven.apache.org/POM/4.0.0"}

KAFKA = ("org.springframework.kafka", "spring-kafka")
BOOT = ("org.springframework.boot", "spring-boot")


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read()


def artifact_path(group: str, artifact: str) -> str:
    return f"{MAVEN_CENTRAL}/{group.replace('.', '/')}/{artifact}"


def versions(group: str, artifact: str) -> list[str]:
    root = ET.fromstring(fetch(f"{artifact_path(group, artifact)}/maven-metadata.xml"))
    return [v.text for v in root.iter("version") if v.text]


def latest_patch(current: str, available: list[str]) -> str:
    match = STABLE.match(current)
    if not match:
        raise ValueError(f"unexpected non-stable pinned version: {current}")
    major, minor, patch = (int(x) for x in match.groups())
    best = patch
    for version in available:
        m = STABLE.match(version)
        if m and int(m.group(1)) == major and int(m.group(2)) == minor:
            best = max(best, int(m.group(3)))
    return f"{major}.{minor}.{best}"


def spring_context_version(kafka_version: str) -> str:
    group, artifact = KAFKA
    pom = ET.fromstring(fetch(f"{artifact_path(group, artifact)}/{kafka_version}/{artifact}-{kafka_version}.pom"))
    for dep in pom.iterfind(".//m:dependencies/m:dependency", POM_NS):
        if dep.findtext("m:artifactId", namespaces=POM_NS) == "spring-context":
            version = dep.findtext("m:version", namespaces=POM_NS)
            if version and STABLE.match(version):
                return version
    raise ValueError(f"no literal spring-context version found in spring-kafka {kafka_version}'s POM")


def pin_pattern(key: str) -> re.Pattern[str]:
    return re.compile(rf'^({re.escape(key)} = ")([^"]+)(")$', re.M)


def read_pin(catalog: str, key: str) -> str | None:
    match = pin_pattern(key).search(catalog)
    return match.group(2) if match else None


def write_pin(catalog: str, key: str, value: str) -> str:
    return pin_pattern(key).sub(lambda m: f"{m.group(1)}{value}{m.group(3)}", catalog, count=1)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--summary", type=Path)
    args = parser.parse_args()

    catalog_path = args.root / "gradle" / "libs.versions.toml"
    readme_path = args.root / "README.md"
    catalog = catalog_path.read_text()
    readme = readme_path.read_text()

    axes = re.findall(r'^spring-kafka-v(\d+) = "', catalog, re.M)
    kafka_versions = versions(*KAFKA)
    boot_versions = versions(*BOOT)

    changes: list[tuple[str, str, str]] = []

    def bump(key: str, new: str) -> None:
        nonlocal catalog
        old = read_pin(catalog, key)
        if old is None:
            raise ValueError(f"{key} not found in {catalog_path}")
        if old != new:
            catalog = write_pin(catalog, key, new)
            changes.append((key, old, new))

    for axis in axes:
        kafka_key = f"spring-kafka-v{axis}"
        kafka_new = latest_patch(read_pin(catalog, kafka_key), kafka_versions)
        kafka_old = read_pin(catalog, kafka_key)
        bump(kafka_key, kafka_new)

        if read_pin(catalog, f"spring-aop-v{axis}") is not None:
            bump(f"spring-aop-v{axis}", spring_context_version(kafka_new))

        boot_key = f"spring-boot-v{axis}"
        boot_old = read_pin(catalog, boot_key)
        if boot_old is not None:
            bump(boot_key, latest_patch(boot_old, boot_versions))

        if kafka_old != kafka_new:
            # README matrix row: | `spring-kafka-kotlin-X.Y` ... | <spring-kafka version> | <min JVM> |
            module = f"spring-kafka-kotlin-{axis[0]}.{axis[1:]}"
            row = re.compile(rf"^(\| `{re.escape(module)}` .*\| ){re.escape(kafka_old)}( \| \d+ \|)$", re.M)
            readme = row.sub(lambda m: f"{m.group(1)}{kafka_new}{m.group(2)}", readme, count=1)

    if changes:
        catalog_path.write_text(catalog)
        readme_path.write_text(readme)
        lines = ["| Catalog key | Before | After |", "|---|---|---|"]
        lines += [f"| `{key}` | {old} | {new} |" for key, old, new in changes]
        summary = "\n".join(lines)
    else:
        summary = "All spring-kafka / spring-boot / spring-aop pins are already on their latest patch release."

    print(summary)
    if args.summary:
        args.summary.write_text(summary + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
