"""Periodic purge of expired temporary data.

Runs inside the orchestrator loop (no extra process). Removes:
- source snapshots whose ``expires_at`` has passed (they can no longer be
  used: ``source_store.get_source_row`` already rejects them);
- uploaded validation datasets older than the configured retention, only when
  that retention is greater than zero (off by default);
- source workspaces under ``MEMORY_WORKSPACE_ROOT`` untouched for longer than
  the configured retention.
"""
from __future__ import annotations

import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from etl_cc.models import SourceSnapshotETL, SourceSnapshotFileETL, ValidationDatasetETL


async def purge_expired_source_snapshots(session: AsyncSession, now: datetime) -> int:
    ids = (
        await session.scalars(
            select(SourceSnapshotETL.id).where(
                SourceSnapshotETL.expires_at.is_not(None),
                SourceSnapshotETL.expires_at < now,
            )
        )
    ).all()
    if not ids:
        return 0
    await session.execute(
        delete(SourceSnapshotFileETL).where(
            SourceSnapshotFileETL.source_snapshot_id.in_(ids)
        )
    )
    await session.execute(delete(SourceSnapshotETL).where(SourceSnapshotETL.id.in_(ids)))
    return len(ids)


async def purge_old_validation_datasets(
    session: AsyncSession, now: datetime, retention_seconds: int
) -> int:
    if retention_seconds <= 0:
        return 0
    cutoff = now - timedelta(seconds=retention_seconds)
    result = await session.execute(
        delete(ValidationDatasetETL).where(ValidationDatasetETL.created_at < cutoff)
    )
    return int(result.rowcount or 0)


def purge_stale_workspaces(
    root: str | Path, retention_seconds: int, now_epoch: float | None = None
) -> list[str]:
    """Delete ``<root>/<kind>/<source_id>`` folders older than the retention."""
    if retention_seconds <= 0:
        return []
    base = Path(root)
    if not base.is_dir():
        return []
    base = base.resolve()
    cutoff = (now_epoch if now_epoch is not None else time.time()) - retention_seconds
    removed: list[str] = []
    for kind_dir in sorted(p for p in base.iterdir() if p.is_dir()):
        for workspace in sorted(p for p in kind_dir.iterdir() if p.is_dir()):
            resolved = workspace.resolve()
            if base not in resolved.parents:  # never follow links out of root
                continue
            if resolved.stat().st_mtime < cutoff:
                shutil.rmtree(resolved, ignore_errors=True)
                removed.append(str(resolved))
    return removed


async def run_housekeeping(
    session: AsyncSession,
    *,
    workspace_root: str,
    workspace_retention_seconds: int,
    validation_dataset_retention_seconds: int,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run every purge once and commit. Returns counts for logging."""
    current = now or datetime.now(timezone.utc)
    snapshots = await purge_expired_source_snapshots(session, current)
    datasets = await purge_old_validation_datasets(
        session, current, validation_dataset_retention_seconds
    )
    await session.commit()
    workspaces = purge_stale_workspaces(
        workspace_root, workspace_retention_seconds, current.timestamp()
    )
    return {
        "source_snapshots_deleted": snapshots,
        "validation_datasets_deleted": datasets,
        "workspaces_deleted": len(workspaces),
    }
