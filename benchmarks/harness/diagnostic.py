"""Instrument one real pipeline in a disposable interpreter. Never mix these timings with CLI runs."""

from __future__ import annotations

import json
import os
import sys
import time
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

from discogskit import EntityDef, PipelineConfig, get_file_writer, get_writer, pipeline
from discogskit.decompress import XmlLease, ensure_xml
from discogskit.entities._def import ChunkArgs
from discogskit.entities._worker import ChunkResult, extract_chunk_to_ipc


def _parse(chunk: ChunkArgs) -> ChunkResult:
    start = time.perf_counter()
    cpu = time.process_time()
    result = extract_chunk_to_ipc(chunk)
    sample = {
        "start": chunk.start,
        "end": chunk.end,
        "pid": os.getpid(),
        "seconds": time.perf_counter() - start,
        "cpu_seconds": time.process_time() - cpu,
    }
    with (
        Path(chunk.file_path).with_name(f"worker-{os.getpid()}.jsonl").open("a") as out
    ):
        out.write(json.dumps(sample) + "\n")
    return result


def main() -> None:
    request = Path(sys.argv[1])
    work = request.parent
    case = json.loads(request.read_text())
    settings = case["settings"]
    target = case["target"]
    path = work / case["input"]
    config = PipelineConfig(
        chunk_mb=settings["chunk_mb"],
        entity=case["entity"],
        gz_path=path,
        keep_xml=False,
        parse_workers=settings["parse_workers"],
        profile=True,
        progress=False,
        strict=False,
        write_queue=settings["write_queue"],
    )
    if target in ("jsonl", "parquet"):
        writer = get_file_writer(work / "output", target)
    else:
        writer = get_writer(
            os.environ["DATABASE_URL"],
            index_workers=settings.get("pg_index_workers", 2),
            schema=case["schema"],
            write_workers=settings.get("pg_write_workers", 1),
        )

    split_seconds = 0.0
    find = EntityDef.find_split_points

    def split(
        entity: EntityDef, file_path: str, target_chunk_bytes: int
    ) -> list[tuple[int, int]]:
        nonlocal split_seconds
        start = time.perf_counter()
        splits = find(entity, file_path, target_chunk_bytes)
        split_seconds = time.perf_counter() - start
        return splits

    def decompress(gz_path: Path, xml_path: Path, workers: int) -> XmlLease:
        return ensure_xml(
            gz_path, xml_path, settings.get("decompress_workers", workers)
        )

    # These are the three call sites the production pipeline already uses. Bind only
    # in this process, never in the regular CLI, and pass a picklable parser to spawn.
    try:
        writer.check(pipeline.ENTITIES[config.entity])
        with (
            patch.object(pipeline, "ensure_xml", decompress),
            patch.object(pipeline, "extract_chunk_to_ipc", _parse),
            patch.object(EntityDef, "find_split_points", split),
        ):
            result = pipeline.run(config, writer)
    finally:
        writer.close()
    timings = asdict(result)
    timings["split_seconds"] = split_seconds
    timings["parse_write_seconds"] = result.t_parse_load - split_seconds
    timings["chunks"] = [
        json.loads(row)
        for p in sorted(work.glob("worker-*.jsonl"))
        for row in p.read_text().splitlines()
    ]
    (work / "timings.json").write_text(json.dumps(timings))


if __name__ == "__main__":
    main()
