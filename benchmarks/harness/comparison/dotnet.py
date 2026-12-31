"""Build the .NET parser of discogs-xml2db with a private, checksum-pinned SDK.

Everything but the published output stays under the ``HOME`` the caller passes, which the caller removes.
"""

from __future__ import annotations

import hashlib
import json
import platform
import shutil
import tarfile
import tempfile
import time
import urllib.request
from http.client import HTTPException
from pathlib import Path
from typing import Any

from .prepare import execute

_SDK_VERSION = "10.0.405"
# The sha512 of each dotnet-sdk archive, from
# https://builds.dotnet.microsoft.com/dotnet/release-metadata/10.0/releases.json
_SDK_SHA512 = {
    "linux-arm64": "edd11c67120c01ca567547f5eaf018fbff6dad7f3bf09b2528b81f4e52c99aec931be3a486552578b988937ef3fabf7a097e9d9fdc91473c79503ae3cee8d7bb",
    "linux-x64": "04194d97c08e371b9a91fa0617ad23dc6b228d3f7c776201c01af1433d569f95f3f30c88c6617c3bbc70f54eb8b4c4333a8b02bdb3ec80fb684dce54e2a37da5",
    "osx-arm64": "4930fde3d05c805ea811953d18fdad639dc5b06d865a24a5cbfa19552ec136b5cd30795d73c9cac5df4ec7e3f8c9236df154d2edb3ee3adbee0156f674cf4543",
    "osx-x64": "7bfabbb3225bf94932bbc22e2bd736b4198c4411845de25e0f20c890acc018d3748932e243110a378d328e4fef46869e484d74078b180fbf596f5ded22db77e5",
}
# The archives are about 240 MB.
_MAX_ARCHIVE_BYTES = 400_000_000
_DOWNLOAD_SECONDS = 600
_PUBLISH_SECONDS = 900
_FEED = "https://api.nuget.org/v3/index.json"
_NUGET_CONFIG = f"""<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="nuget.org" value="{_FEED}" />
  </packageSources>
  <fallbackPackageFolders>
    <clear />
  </fallbackPackageFolders>
</configuration>
"""
# The publish flags of upstream's release workflow.
_PUBLISH_FLAGS = (
    "--configuration=Release",
    "--self-contained=true",
    "-p:PublishSingleFile=true",
    "-p:PublishTrimmed=true",
    "-p:DebugType=None",
)
# What the build needs from the caller's environment; everything else is left out.
_INHERITED = (
    "PATH",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
)


def _rid() -> str:
    system = {"Darwin": "osx", "Linux": "linux"}.get(platform.system())
    machine = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "x64"}.get(
        platform.machine()
    )
    rid = f"{system}-{machine}"
    if rid not in _SDK_SHA512:
        raise RuntimeError(
            f"no .NET SDK is pinned for {platform.system()} {platform.machine()}"
        )
    return rid


def _download(url: str, sha512: str, path: Path) -> None:
    deadline = time.monotonic() + _DOWNLOAD_SECONDS
    digest = hashlib.sha512()
    size = 0
    try:
        with (
            urllib.request.urlopen(url, timeout=60) as response,
            path.open("xb") as archive,
        ):
            # read1 returns what has arrived, so a slow server can't hold off the deadline.
            while chunk := response.read1(1 << 20):
                size += len(chunk)
                if size > _MAX_ARCHIVE_BYTES:
                    raise RuntimeError(f"{url} is over {_MAX_ARCHIVE_BYTES} bytes")
                if time.monotonic() > deadline:
                    raise RuntimeError(
                        f"{url} took over {_DOWNLOAD_SECONDS} seconds to download"
                    )
                digest.update(chunk)
                archive.write(chunk)
    except (HTTPException, OSError) as error:
        raise RuntimeError(f"cannot download {url}: {error}") from error
    if digest.hexdigest() != sha512:
        raise RuntimeError(f"{url} doesn't match its pinned sha512")


def _environment(env: dict[str, str], root: Path) -> dict[str, str]:
    directories = {
        "HOME": "home",
        "DOTNET_CLI_HOME": "home",
        "TMPDIR": "tmp",
        "NUGET_PACKAGES": "packages",
        "NUGET_HTTP_CACHE_PATH": "http-cache",
        "NUGET_PLUGINS_CACHE_PATH": "plugins-cache",
        "NUGET_SCRATCH": "scratch",
    }
    for name in set(directories.values()):
        (root / name).mkdir()
    return {
        **{name: env[name] for name in _INHERITED if name in env},
        **{name: str(root / value) for name, value in directories.items()},
        "DOTNET_ROOT": str(root / "sdk"),
        "DOTNET_MULTILEVEL_LOOKUP": "0",
        "DOTNET_CLI_TELEMETRY_OPTOUT": "1",
        "DOTNET_NOLOGO": "1",
        "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1",
        "DOTNET_GENERATE_ASPNET_CERTIFICATE": "false",
        "DOTNET_ADD_GLOBAL_TOOLS_TO_PATH": "false",
        "DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE": "1",
        "DOTNET_CLI_USE_MSBUILD_SERVER": "0",
        "MSBUILDDISABLENODEREUSE": "1",
        "UseSharedCompilation": "false",
        # The SDK then runs on a Linux host without ICU; the project is invariant itself.
        "DOTNET_SYSTEM_GLOBALIZATION_INVARIANT": "1",
    }


def build(
    source: Path,
    destination: Path,
    *,
    env: dict[str, str],
    revision: str,
    lock: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Publish the parser of ``source``, a discogs-xml2db tree, as ``destination/discogs``.

    Return the JSON serializable inventory of what built it, with NuGet's lock file under ``lock``. Passed back, that
    ``lock`` restores the same packages or fails; it doesn't cover the runtime packs, which ``packages`` lists.
    Raise ``RuntimeError`` when the parser can't be built.
    """
    rid = _rid()
    url = f"https://builds.dotnet.microsoft.com/dotnet/Sdk/{_SDK_VERSION}/dotnet-sdk-{_SDK_VERSION}-{rid}.tar.gz"
    root = Path(tempfile.mkdtemp(prefix="dotnet-", dir=env["HOME"])).resolve()

    archive = root / "sdk.tar.gz"
    _download(url, _SDK_SHA512[rid], archive)
    with tarfile.open(archive) as sdk:
        sdk.extractall(root / "sdk", filter="data")
    archive.unlink()

    # Restore and build write next to the project, so they get a copy of it.
    work = root / "src"
    shutil.copytree(
        source / "alternatives" / "dotnet",
        work,
        ignore=shutil.ignore_patterns("bin", "obj", "tests"),
    )
    (work / "NuGet.config").write_text(_NUGET_CONFIG, encoding="utf-8")
    # The project copy has no .git. Otherwise the SDK can stamp the harness checkout's commit.
    flags = [*_PUBLISH_FLAGS, f"-p:SourceRevisionId={revision}"]
    lock_file = work / "discogs" / "packages.lock.json"
    if lock is None:
        restore = "-p:RestorePackagesWithLockFile=true"
    else:
        lock_file.write_text(json.dumps(lock), encoding="utf-8")
        restore = "-p:RestoreLockedMode=true"
    execute(
        [
            str(root / "sdk" / "dotnet"),
            "publish",
            "discogs/discogs.csproj",
            f"--runtime={rid}",
            f"--output={destination}",
            *flags,
            restore,
            # One MSBuild node and no build servers: nothing outlives the command.
            "--disable-build-servers",
            "-maxcpucount:1",
        ],
        cwd=work,
        env=_environment(env, root),
        timeout=_PUBLISH_SECONDS,
    )
    if not (destination / "discogs").is_file():
        raise RuntimeError("dotnet publish wrote no discogs executable")

    # The lock file leaves out the runtime packs, so list every package that was downloaded too.
    packages = [
        {
            "name": path.parent.parent.name,
            "version": path.parent.name,
            "sha512": path.read_text(encoding="ascii").strip(),
        }
        for path in sorted((root / "packages").glob("*/*/*.nupkg.sha512"))
    ]
    runtime = f"microsoft.netcore.app.runtime.{rid}"
    versions = [p["version"] for p in packages if p["name"] == runtime]
    if len(versions) != 1:
        raise RuntimeError(f"restore didn't download one version of {runtime}")
    return {
        "rid": rid,
        "sdk": {"version": _SDK_VERSION, "url": url, "sha512": _SDK_SHA512[rid]},
        "runtime_version": versions[0],
        "publish_flags": flags,
        "package_source": _FEED,
        "packages": packages,
        "lock": json.loads(lock_file.read_text(encoding="utf-8-sig")),
    }
