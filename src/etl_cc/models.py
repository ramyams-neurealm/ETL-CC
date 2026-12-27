"""Database, API, and canonical models for ETL CC source ingestion."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, HttpUrl, SecretStr
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from pgvector.sqlalchemy import Vector

from etl_cc.config import settings
from etl_cc.database import Base

ETL_SCHEMA = settings.pg_schema
ProductCode = Literal["INFORMATICA", "DATASTAGE", "AB_INITIO"]
MethodCode = Literal[
    "POWERCENTER",
    "GITHUB",
    "XML_UPLOAD",
    "AB_INITIO_GRAPH_UPLOAD",
    "DSX_UPLOAD",
]
ConnectionType = MethodCode
EnvironmentType = Literal["DEV", "STAGING", "PROD"]


class ValidationDatabaseConnectionETL(Base):
    __tablename__ = "validation_database_connection_etl"
    __table_args__ = (UniqueConstraint("connection_name", name="uq_validation_db_connection_name"), {"schema": ETL_SCHEMA})
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    connection_name: Mapped[str] = mapped_column(String(200), nullable=False)
    database_type: Mapped[str] = mapped_column(String(30), nullable=False)
    connection_config: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    credential_ciphertext: Mapped[str] = mapped_column(Text, nullable=False)
    credential_algorithm: Mapped[str] = mapped_column(String(30), nullable=False, default="FERNET")
    credential_key_version: Mapped[str] = mapped_column(String(30), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

class SourceSnapshotETL(Base):
    """Temporary source content stored in PostgreSQL until canonicalization."""

    __tablename__ = "source_snapshot_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source_id: Mapped[str] = mapped_column(String(100), unique=True, index=True, nullable=False)
    connection_type: Mapped[str] = mapped_column(String(30), nullable=False)
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    source_content: Mapped[bytes | None] = mapped_column(LargeBinary)
    content_hash: Mapped[str | None] = mapped_column(String(64))
    content_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="PENDING")
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class SourceSnapshotFileETL(Base):
    """One XML file belonging to a temporary uploaded source package."""

    __tablename__ = "source_snapshot_file_etl"
    __table_args__ = (
        UniqueConstraint(
            "source_snapshot_id",
            "file_name",
            name="uq_source_snapshot_file_name",
        ),
        {"schema": ETL_SCHEMA},
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=True,
    )
    source_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey(
            f"{ETL_SCHEMA}.source_snapshot_etl.id",
            ondelete="CASCADE",
        ),
        nullable=False,
        index=True,
    )
    file_name: Mapped[str] = mapped_column(
        String(500),
        nullable=False,
    )
    content_binary: Mapped[bytes] = mapped_column(
        LargeBinary,
        nullable=False,
    )
    content_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )
    content_size_bytes: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
    )
    object_summary: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        default=dict,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class ValidationDatasetETL(Base):
    """Validation input content stored only in PostgreSQL."""

    __tablename__ = "validation_dataset_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    upload_id: Mapped[str] = mapped_column(String(100), unique=True, index=True, nullable=False)
    file_name: Mapped[str] = mapped_column(String(500), nullable=False)
    file_format: Mapped[str] = mapped_column(String(20), nullable=False)
    content_binary: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    row_count: Mapped[int] = mapped_column(Integer, nullable=False)
    detected_columns: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class RepositoryETL(Base):
    """Store one configured ETL source and its ingestion method."""

    __tablename__ = "repository_etl"
    __table_args__ = (
        UniqueConstraint(
            "repository_name",
            "environment",
            name="uq_repository_etl_name_environment",
        ),
        CheckConstraint(
            "connection_type IN ('POWERCENTER', 'GITHUB', 'XML_UPLOAD', 'AB_INITIO_GRAPH_UPLOAD','DSX_UPLOAD')",
            name="ck_repository_etl_connection_type",
        ),
        Index("ix_repository_etl_connection_type", "connection_type"),
        {"schema": ETL_SCHEMA},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    repository_name: Mapped[str] = mapped_column(String(200), nullable=False)
    source_type: Mapped[str] = mapped_column(String(50), nullable=False)
    connection_type: Mapped[str] = mapped_column(String(30), nullable=False)
    environment: Mapped[str] = mapped_column(String(30), nullable=False)
    connection_config: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    source_content: Mapped[bytes | None] = mapped_column(LargeBinary)
    credential_ciphertext: Mapped[str | None] = mapped_column(Text, nullable=True)
    credential_algorithm: Mapped[str | None] = mapped_column(String(30), nullable=True)
    credential_key_version: Mapped[str | None] = mapped_column(String(30), nullable=True)
    connection_status: Mapped[str] = mapped_column(String(30), nullable=False, default="CONNECTED")
    last_tested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_discovered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class ETLObjectETL(Base):
    """Store one normalized ETL mapping and its discovery enrichment."""

    __tablename__ = "etl_object_etl"
    __table_args__ = (
        UniqueConstraint(
            "repository_id",
            "source_object_key",
            name="uq_etl_object_etl_repository_source_key",
        ),
        {"schema": ETL_SCHEMA},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    repository_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.repository_etl.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    source_object_key: Mapped[str] = mapped_column(String(500), nullable=False)
    object_name: Mapped[str] = mapped_column(String(300), nullable=False, index=True)
    object_type: Mapped[str] = mapped_column(String(50), nullable=False, default="MAPPING")
    folder_path: Mapped[str | None] = mapped_column(String(500))
    source_definition: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    business_purpose: Mapped[str | None] = mapped_column(Text)
    business_rules: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    parameters: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    prerequisites: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    lineage: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    dependencies: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    complexity: Mapped[str | None] = mapped_column(String(20))
    complexity_score: Mapped[int | None] = mapped_column(Integer)
    complexity_breakdown: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict
    )
    complexity_version: Mapped[str | None] = mapped_column(String(50))
    transformation_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    migration_wave: Mapped[int | None] = mapped_column(Integer)
    has_dependency_cycle: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_version: Mapped[str | None] = mapped_column(String(100))
    content_hash: Mapped[str] = mapped_column(String(128), nullable=False)
    discovery_status: Mapped[str] = mapped_column(String(30), nullable=False, default="DISCOVERED")
    migration_status: Mapped[str] = mapped_column(String(30), nullable=False, default="NOT_STARTED")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class WorkflowRunETL(Base):
    __tablename__ = "workflow_run_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_id: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    batch_id: Mapped[str | None] = mapped_column(String(100), index=True)
    repository_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.repository_etl.id", ondelete="CASCADE"), nullable=False, index=True
    )
    etl_object_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"), index=True
    )
    current_stage: Mapped[str] = mapped_column(String(30), nullable=False, default="DISCOVERY")
    overall_status: Mapped[str] = mapped_column(String(30), nullable=False, default="QUEUED", index=True)
    job_type: Mapped[str] = mapped_column(String(40), nullable=False, default="DISCOVERY")
    job_status: Mapped[str] = mapped_column(String(30), nullable=False, default="QUEUED", index=True)
    scope_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    failure_stage: Mapped[str | None] = mapped_column(String(30))
    failure_reason: Mapped[str | None] = mapped_column(Text)
    recommendation: Mapped[str | None] = mapped_column(Text)
    approval_status: Mapped[str] = mapped_column(String(30), nullable=False, default="NOT_REQUIRED")
    approval_details: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_by: Mapped[str | None] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class AgentResponseETL(Base):
    __tablename__ = "agent_response_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_run_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    etl_object_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    agent_name: Mapped[str] = mapped_column(String(100), nullable=False)
    agent_version: Mapped[str] = mapped_column(String(30), nullable=False, default="1.0.0")
    stage_name: Mapped[str] = mapped_column(String(50), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    request_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    response_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    # What the prompt contained: sections, token counts, trims/drops, hashes.
    context_manifest: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict
    )
    prompt_name: Mapped[str | None] = mapped_column(String(100))
    prompt_version: Mapped[str | None] = mapped_column(String(30))
    model_name: Mapped[str | None] = mapped_column(String(100))
    input_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    output_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(Text)
    recommendation: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class HumanReviewETL(Base):
    """One request for a human decision that pauses a workflow (harness HITL)."""

    __tablename__ = "human_review_etl"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'APPROVED', 'REJECTED', 'CHANGES_REQUESTED')",
            name="ck_human_review_etl_status",
        ),
        Index("ix_human_review_etl_status", "status"),
        {"schema": ETL_SCHEMA},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_run_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    migration_workflow_id: Mapped[str | None] = mapped_column(String(100), index=True)
    etl_object_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"),
        index=True,
    )
    stage: Mapped[str] = mapped_column(String(30), nullable=False)
    reason_code: Mapped[str] = mapped_column(String(60), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="PENDING")
    reviewer: Mapped[str | None] = mapped_column(String(200))
    comment: Mapped[str | None] = mapped_column(Text)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class WorkerHeartbeatETL(Base):
    """Liveness of each running worker process (harness observability)."""

    __tablename__ = "worker_heartbeat_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    worker_id: Mapped[str] = mapped_column(String(200), primary_key=True)
    process_name: Mapped[str] = mapped_column(String(60), nullable=False)
    host_name: Mapped[str | None] = mapped_column(String(200))
    process_id: Mapped[int | None] = mapped_column(Integer)
    details: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class WorkflowEventETL(Base):
    __tablename__ = "workflow_event_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_run_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="CASCADE"), nullable=False, index=True
    )
    agent_response_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.agent_response_etl.id", ondelete="SET NULL")
    )
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    stage_name: Mapped[str | None] = mapped_column(String(50))
    status: Mapped[str | None] = mapped_column(String(30))
    progress_percentage: Mapped[int | None] = mapped_column(Integer)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    event_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    actor_type: Mapped[str] = mapped_column(String(30), nullable=False, default="SYSTEM")
    actor_id: Mapped[str | None] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class GeneratedArtifactETL(Base):
    __tablename__ = "generated_artifact_etl"
    __table_args__ = (
        UniqueConstraint(
            "workflow_run_id",
            "etl_object_id",
            "artifact_type",
            "artifact_version",
            name="uq_generated_artifact_etl_version",
        ),
        {"schema": ETL_SCHEMA},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_run_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="CASCADE"),
        nullable=False,
    )
    etl_object_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    artifact_type: Mapped[str] = mapped_column(String(80), nullable=False)
    artifact_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    file_name: Mapped[str] = mapped_column(String(500), nullable=False)
    storage_provider: Mapped[str] = mapped_column(String(50), nullable=False, default="LOCAL")
    storage_path: Mapped[str] = mapped_column(Text, nullable=False)
    git_path: Mapped[str | None] = mapped_column(Text)
    content_hash: Mapped[str] = mapped_column(String(128), nullable=False)
    media_type: Mapped[str | None] = mapped_column(String(150))
    validation_status: Mapped[str | None] = mapped_column(String(30))
    is_deployable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class ArtifactContentETL(Base):
    """Generated artifact content stored permanently in PostgreSQL."""

    __tablename__ = "artifact_content_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)

    artifact_id: Mapped[int] = mapped_column(
        ForeignKey(
            f"{ETL_SCHEMA}.generated_artifact_etl.id",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )
    content_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    content_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True),
        nullable=True,
    )
    content_binary: Mapped[bytes | None] = mapped_column(
        LargeBinary,
        nullable=True,
    )
    content_size_bytes: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
    )
    encoding: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        default="UTF-8",
        server_default="UTF-8",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class KnowledgeBaseETL(Base):
    __tablename__ = "knowledge_base_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    repository_id: Mapped[int | None] = mapped_column(ForeignKey(f"{ETL_SCHEMA}.repository_etl.id", ondelete="SET NULL"), nullable=True, index=True)
    etl_object_id: Mapped[int | None] = mapped_column(ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"), nullable=True, index=True)
    workflow_run_id: Mapped[int | None] = mapped_column(ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="SET NULL"), nullable=True)
    knowledge_type: Mapped[str] = mapped_column(String(80), nullable=False)
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    metadata_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    content_hash: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    embedding: Mapped[list[float] | None] = mapped_column(Vector(settings.rag_embedding_dimensions), nullable=True)
    embedding_model: Mapped[str | None] = mapped_column(String(100), nullable=True)
    embedding_status: Mapped[str] = mapped_column(String(30), nullable=False, default="PENDING")
    embedding_content_hash: Mapped[str | None] = mapped_column(String(128), nullable=True)
    embedding_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    embedded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    approval_status: Mapped[str] = mapped_column(String(30), nullable=False, default="PENDING")
    confidence_score: Mapped[int | None] = mapped_column(Integer, nullable=True)
    source_agent: Mapped[str | None] = mapped_column(String(100), nullable=True)
    source_user: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class RAGRetrievalEventETL(Base):
    __tablename__ = "rag_retrieval_event_etl"
    __table_args__ = ({"schema": ETL_SCHEMA},)
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_run_id: Mapped[int | None] = mapped_column(ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="SET NULL"))
    repository_id: Mapped[int | None] = mapped_column(ForeignKey(f"{ETL_SCHEMA}.repository_etl.id", ondelete="SET NULL"), index=True)
    etl_object_id: Mapped[int | None] = mapped_column(ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"), index=True)
    query_hash: Mapped[str] = mapped_column(String(128), nullable=False)
    embedding_model: Mapped[str] = mapped_column(String(100), nullable=False)
    candidate_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    retrieved_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    accepted_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    top_similarity: Mapped[float | None] = mapped_column(nullable=True)
    average_similarity: Mapped[float | None] = mapped_column(nullable=True)
    retrieval_duration_ms: Mapped[float] = mapped_column(nullable=False, default=0.0)
    context_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    contributed_to_prompt: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    calculation_basis: Mapped[str] = mapped_column(String(40), nullable=False, default="BASELINE_NOT_CONFIGURED")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class ValidationTestCaseETL(Base):
    """Store one UI-ready validation test-case result."""

    __tablename__ = "validation_test_case_etl"
    __table_args__ = (
        UniqueConstraint(
            "workflow_run_id",
            "etl_object_id",
            "test_id",
            name="uq_validation_test_case_scope",
        ),
        {"schema": ETL_SCHEMA},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_run_id: Mapped[int] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.workflow_run_etl.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    etl_object_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.etl_object_etl.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    agent_response_id: Mapped[int | None] = mapped_column(
        ForeignKey(f"{ETL_SCHEMA}.agent_response_etl.id", ondelete="SET NULL"),
        nullable=True,
    )
    test_id: Mapped[str] = mapped_column(String(100), nullable=False)
    test_name: Mapped[str] = mapped_column(String(500), nullable=False)
    category: Mapped[str] = mapped_column(String(100), nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="PLANNED")
    severity: Mapped[str] = mapped_column(String(30), nullable=False, default="MEDIUM")
    expected_result: Mapped[str | None] = mapped_column(Text)
    actual_result: Mapped[str | None] = mapped_column(Text)
    details: Mapped[str | None] = mapped_column(Text)
    evidence_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    duration_milliseconds: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class PowerCenterConnectionRequest(BaseModel):
    product_code: ProductCode
    method_code: MethodCode
    connection_name: str = Field(min_length=2, max_length=200)
    environment: EnvironmentType
    host: str = Field(min_length=1, max_length=255)
    port: int = Field(ge=1, le=65535)
    domain_name: str = Field(min_length=1, max_length=200)
    repository_name: str = Field(min_length=1, max_length=200)
    security_domain: str = Field(default="Native", max_length=100)
    username: str = Field(min_length=1, max_length=200)
    password: SecretStr


class GitHubConnectionRequest(BaseModel):
    product_code: ProductCode
    method_code: MethodCode
    connection_name: str = Field(min_length=2, max_length=200)
    environment: EnvironmentType
    repository_url: HttpUrl
    branch: str = Field(default="main", min_length=1, max_length=255)
    folder_path: str = Field(default="", max_length=1000)
    access_token: SecretStr | None = None


class AbInitioGraphUploadRequest(BaseModel):
    product_code: Literal["AB_INITIO"] = "AB_INITIO"
    method_code: Literal["AB_INITIO_GRAPH_UPLOAD"] = "AB_INITIO_GRAPH_UPLOAD"
    connection_name: str = Field(min_length=2, max_length=200)
    environment: EnvironmentType


class MappingSummary(BaseModel):
    source_object_key: str
    mapping_name: str
    folder_name: str | None = None
    object_type: str = "MAPPING"
    selectable: bool = True
    source_reference: str | None = None


class SourceAnalysisResponse(BaseModel):
    status: Literal["SUCCESS"]
    message: str
    product_code: ProductCode
    method_code: MethodCode
    connection_type: ConnectionType
    source_id: str
    test_token: str
    expires_in_seconds: int
    mapping_count: int
    mappings: list[MappingSummary] = Field(default_factory=list)


class StartDiscoveryRequest(BaseModel):
    source_id: str
    test_token: str
    scope_type: Literal["ENTIRE_REPOSITORY", "SELECTED_MAPPINGS"]
    selected_mapping_keys: list[str] = Field(default_factory=list)


class SaveRepositoryResponse(BaseModel):
    repository_id: int
    workflow_id: str
    status: Literal["QUEUED"]
    message: str


class RepositoryResponse(BaseModel):
    repository_id: int
    repository_name: str
    source_type: str
    connection_type: str
    environment: str
    connection_status: str
    connection_config: dict[str, Any]
    created_at: datetime


class MappingInventoryResponse(BaseModel):
    etl_object_id: int
    repository_id: int
    source_object_key: str
    mapping_name: str
    folder_name: str | None
    complexity: str | None
    complexity_score: int | None = None
    transformation_count: int
    migration_wave: int | None
    discovery_status: str
    migration_status: str
    stage: str = "DISCOVERY"
    status: str = "PENDING"
    result: str = "PENDING"
    confidence: float | None = None
    human_review_required: bool = False
    has_dependency_cycle: bool = False


class CanonicalField(BaseModel):
    name: str
    data_type: str
    precision: int | None = None
    scale: int | None = None
    nullable: bool = True


class CanonicalDataset(BaseModel):
    name: str
    dataset_type: str
    connection_name: str | None = None
    fields: list[CanonicalField] = Field(default_factory=list)
    properties: dict[str, Any] = Field(default_factory=dict)


class CanonicalPort(BaseModel):
    name: str
    direction: str
    data_type: str | None = None
    expression: str | None = None
    properties: dict[str, Any] = Field(default_factory=dict)


class CanonicalTransformation(BaseModel):
    name: str
    transformation_type: str
    ports: list[CanonicalPort] = Field(default_factory=list)
    properties: dict[str, Any] = Field(default_factory=dict)


class CanonicalConnector(BaseModel):
    from_instance: str
    to_instance: str
    from_field: str | None = None
    to_field: str | None = None


class CanonicalParameter(BaseModel):
    name: str
    parameter_type: str | None = None
    data_type: str | None = None
    default_value: str | None = None
    scope: str | None = None


class CanonicalDependency(BaseModel):
    upstream_object_key: str
    downstream_object_key: str
    dependency_source: str
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)


class CanonicalBusinessRule(BaseModel):
    rule_type: str
    description: str
    source_expression: str | None = None
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)


class CanonicalMapping(BaseModel):
    source_vendor: str
    source_object_key: str
    mapping_name: str
    folder_name: str | None = None
    description: str | None = None
    sources: list[CanonicalDataset] = Field(default_factory=list)
    targets: list[CanonicalDataset] = Field(default_factory=list)
    transformations: list[CanonicalTransformation] = Field(default_factory=list)
    connectors: list[CanonicalConnector] = Field(default_factory=list)
    sessions: list[dict[str, Any]] = Field(default_factory=list)
    workflows: list[dict[str, Any]] = Field(default_factory=list)
    parameters: list[CanonicalParameter] = Field(default_factory=list)
    business_rules: list[CanonicalBusinessRule] = Field(default_factory=list)
    dependencies: list[CanonicalDependency] = Field(default_factory=list)
    source_metadata: dict[str, Any] = Field(default_factory=dict)

class ComplexityDistribution(BaseModel):
    LOW: int = 0
    MEDIUM: int = 0
    HIGH: int = 0
    VERY_HIGH: int = 0
    UNKNOWN: int = 0


class DiscoverySummaryResponse(BaseModel):
    repository_id: int
    total_mappings: int
    need_to_discover: int
    discovered: int
    complexity_distribution: ComplexityDistribution
    ready: int
    review_required: int
    blocked: int
    dependency_cycles: int
    total_input_tokens: int
    total_output_tokens: int


class DiscoveryOperationalMetrics(BaseModel):
    """Repository-scoped operational KPIs for the Discovery dashboard."""

    automation_rate: float = 0.0
    total_mappings: int = 0
    converted_mappings: int = 0
    pending_mappings: int = 0
    failed_mappings: int = 0
    review_required_mappings: int = 0
    failure_rate: float = 0.0
    review_rate: float = 0.0
    coverage_percentage: float = 0.0
    total_objects: int = 0
    total_discovery_objects: int = 0
    discovered_objects: int = 0
    undiscovered_objects: int = 0
    overall_agent_success_rate: float = 0.0
    total_agent_runs: int = 0
    agent_terminal_runs: int = 0
    successful_agent_runs: int = 0
    failed_agent_runs: int = 0
    running_agent_runs: int = 0
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_tokens: int = 0
    average_tokens_per_mapping: float = 0.0
    avg_agent_runs_per_mapping: float = 0.0
    mappings_requiring_review: int = 0
    mappings_not_requiring_review: int = 0
    review_required_rate: float = 0.0
    agent_breakdown: dict[str, dict[str, int | float]] = Field(
        default_factory=dict
    )


class MappingDiscoveryDetailsResponse(BaseModel):
    etl_object_id: int
    repository_id: int
    source_object_key: str
    mapping_name: str
    folder_name: str | None
    business_purpose: str | None
    business_rules: list[dict[str, Any]] = Field(default_factory=list)
    prerequisites: list[dict[str, Any]] = Field(default_factory=list)
    complexity: str | None
    complexity_score: int | None
    complexity_version: str | None = None
    complexity_details: dict[str, Any] = Field(default_factory=dict)
    complexity_reasons: list[str] = Field(default_factory=list)
    risks: list[dict[str, Any]] = Field(default_factory=list)
    unsupported_constructs: list[str] = Field(default_factory=list)
    assumptions: list[dict[str, Any]] = Field(default_factory=list)
    migration_recommendations: list[str] = Field(default_factory=list)
    confidence: float | None
    human_review_required: bool
    human_review_triggers: list[str] = Field(default_factory=list)
    gliner_decision: str | None = None
    gliner_confidence: float | None = None
    readiness_status: str
    discovery_status: str
    model_name: str | None
    prompt_name: str | None
    prompt_version: str | None
    input_tokens: int
    output_tokens: int
    agent_response_id: int | None
    analyzed_at: datetime | None


class MappingLineageDetailsResponse(BaseModel):
    etl_object_id: int
    repository_id: int
    mapping_name: str
    lineage: dict[str, Any] = Field(default_factory=dict)
    dependencies: dict[str, Any] = Field(default_factory=dict)
    migration_wave: int | None
    has_dependency_cycle: bool


class DependencyPlanResponse(BaseModel):
    workflow_id: str
    repository_id: int
    status: str
    model_name: str | None
    response_payload: dict[str, Any] = Field(default_factory=dict)
    agent_response_id: int
    completed_at: datetime | None


class AgentResponseSummary(BaseModel):
    agent_response_id: int
    workflow_id: str
    etl_object_id: int | None
    agent_name: str
    agent_version: str
    stage_name: str
    attempt_number: int
    status: str
    model_name: str | None
    prompt_name: str | None
    prompt_version: str | None
    input_tokens: int
    output_tokens: int
    error_message: str | None
    recommendation: str | None
    request_payload: dict[str, Any] = Field(default_factory=dict)
    response_payload: dict[str, Any] = Field(default_factory=dict)
    started_at: datetime | None
    completed_at: datetime | None
    created_at: datetime


class MigrationValidationOptions(BaseModel):
    input_mode: Literal["SIMULATE"] = "SIMULATE"
    minimum_functional_parity: float = Field(default=0.95, ge=0.0, le=1.0)
    target_row_count: int = Field(default=1000, ge=1, le=10000)


class StartMigrationRequest(BaseModel):
    repository_id: int
    etl_object_ids: list[int] = Field(min_length=1)
    target_platform: Literal["DATABRICKS"] = "DATABRICKS"
    target_framework: Literal["PYSPARK"] = "PYSPARK"
    follow_migration_waves: bool = True
    validation_options: MigrationValidationOptions = Field(
        default_factory=MigrationValidationOptions
    )


class StartMigrationResponse(BaseModel):
    migration_id: str
    conversion_workflow_id: str
    repository_id: int
    status: Literal["QUEUED"]
    current_stage: Literal["CONVERSION"] = "CONVERSION"
    mapping_count: int
    message: str


class RAGAutomationMetrics(BaseModel):
    """Persisted-data metrics used by the migration RAG savings dashboard."""

    manual_hours_required: float = 0.0
    manual_cost: float = 0.0
    effort_saved_hours: float = 0.0
    effort_saved_percentage: float = 0.0
    baseline_total_tokens: int = 0
    token_utilization_saved: int = 0
    token_reduction_percentage: float = 0.0
    actual_total_tokens: int = 0
    token_savings_status: str = "NO_RAG_CONTRIBUTION"
    retrieved_context_tokens: int = 0
    prompt_compression_savings: int = 0
    rag_token_impact: int = 0
    rag_token_impact_status: str = "NO_CHANGE"
    cost_saved: float = 0.0
    cost_saved_percentage: float = 0.0
    total_successful_patterns: int = 0
    total_successful_patterns_status: str = "CALCULATED"
    knowledge_reuse_rate: float = 0.0
    knowledge_reuse_status: str = "NO_SUCCESSFUL_PATTERNS"
    rag_contribution_rate: float = 0.0
    rag_contribution_status: str = "NO_MIGRATION_MAPPINGS"
    retrieval_success_rate: float = 0.0
    retrieval_status: str = "NO_RETRIEVAL_DATA"
    candidate_count: int = 0
    accepted_count: int = 0
    used_for_generation: bool = False
    economics_status: str = "NO_ECONOMICS_DATA"


class StartConversionRequest(BaseModel):
    repository_id: int
    etl_object_ids: list[int] = Field(min_length=1)
    migration_id: str | None = None
    target_platform: Literal["DATABRICKS"] = "DATABRICKS"
    target_framework: Literal["PYSPARK"] = "PYSPARK"
    follow_migration_waves: bool = True


class StartConversionResponse(BaseModel):
    workflow_id: str
    repository_id: int
    status: Literal["QUEUED"]
    mapping_count: int
    message: str


class ConversionMappingResponse(BaseModel):
    etl_object_id: int
    mapping_name: str
    migration_wave: int | None
    migration_status: str
    latest_conversion: dict[str, Any] | None = None
    latest_critique: dict[str, Any] | None = None


class ArtifactResponse(BaseModel):
    artifact_id: int
    workflow_id: str
    etl_object_id: int | None
    artifact_type: str
    artifact_version: int
    file_name: str
    storage_provider: str
    storage_path: str
    content_hash: str
    media_type: str | None
    validation_status: str | None
    is_deployable: bool
    created_at: datetime


class ArtifactContentResponse(ArtifactResponse):
    content: str



class SimulationOptions(BaseModel):
    target_row_count: int = Field(default=1000, ge=1, le=10000)
    include_null_cases: bool = True
    include_boundary_cases: bool = True
    include_negative_cases: bool = True
    include_duplicate_cases: bool = False

class DatasetFileInput(BaseModel):
    upload_id: str = Field(min_length=40, max_length=40)
    dataset_name: str = Field(min_length=1, max_length=200)

class DatabaseTableSelection(BaseModel):
    connection_id: int
    dataset_name: str = Field(min_length=1, max_length=200)
    schema_name: str = Field(min_length=1, max_length=128)
    table_name: str = Field(min_length=1, max_length=128)

class DatabaseTablesInput(BaseModel):
    validation_type: Literal["EXECUTE_AND_COMPARE", "TABLE_TO_TABLE_COMPARE"] = "EXECUTE_AND_COMPARE"
    source_tables: list[DatabaseTableSelection] = Field(min_length=1)
    target_table: DatabaseTableSelection | None = None
    comparison_keys: list[str] = Field(default_factory=list)
    row_limit: int = Field(default=10000, ge=1, le=100000)

class ValidationDatasetUploadResponse(BaseModel):
    upload_id: str
    file_name: str
    file_format: str
    row_count: int
    detected_columns: list[str]

class DatabaseConnectionCreateRequest(BaseModel):
    connection_name: str = Field(min_length=1,max_length=200)
    database_type: Literal["POSTGRESQL"] = "POSTGRESQL"
    host: str
    port: int = Field(default=5432,ge=1,le=65535)
    database_name: str
    username: str
    password: SecretStr
    ssl_mode: str = "prefer"

class DatabaseConnectionResponse(BaseModel):
    connection_id: int
    connection_name: str
    database_type: str
    host: str
    port: int
    database_name: str
    username: str

class StartValidationRequest(BaseModel):
    repository_id: int
    etl_object_ids: list[int] = Field(min_length=1)
    conversion_workflow_id: str = Field(min_length=1, max_length=100)
    validation_mode: Literal["STATIC_AND_UNIT_TEST"] = "STATIC_AND_UNIT_TEST"
    minimum_functional_parity: float = Field(default=0.95, ge=0.0, le=1.0)
    input_mode: Literal["SIMULATE", "DATASET_FILE", "DATABASE_TABLES"] = "SIMULATE"
    simulation_options: SimulationOptions | None = None
    dataset_files: list[DatasetFileInput] = Field(default_factory=list)
    database_tables: DatabaseTablesInput | None = None


class StartValidationResponse(BaseModel):
    workflow_id: str
    repository_id: int
    status: Literal["QUEUED"]
    mapping_count: int
    message: str


class ValidationMappingResponse(BaseModel):
    etl_object_id: int
    mapping_name: str
    migration_status: str
    schema_validation: str | None = None
    target_execution: str | None = None
    schema_validation_details: dict[str, Any] | None = None
    target_execution_details: dict[str, Any] | None = None
    static_validation: dict[str, Any] | None = None
    unit_test_execution: dict[str, Any] | None = None
    functional_parity: dict[str, Any] | None = None


class ValidationReportResponse(BaseModel):
    workflow_id: str
    repository_id: int
    overall_status: str
    mapping_count: int
    passed_mappings: int
    failed_mappings: int
    total_tests: int
    passed_tests: int
    failed_tests: int
    skipped_tests: int
    human_review_required: bool = False
    gliner_uncertain: bool | None = None
    gliner_confidence: float | None = None
    mappings: list[ValidationMappingResponse] = Field(default_factory=list)


class ValidationTestCaseResponse(BaseModel):
    test_case_id: int
    workflow_id: str
    etl_object_id: int | None
    mapping_name: str | None
    test_id: str
    test_name: str
    category: str
    status: str
    severity: str
    expected_result: str | None
    actual_result: str | None
    details: str | None
    evidence_payload: dict[str, Any] = Field(default_factory=dict)
    duration_seconds: float
    created_at: datetime
    updated_at: datetime


class GitHubDeploymentTargetTestRequest(BaseModel):
    connection_name: str = Field(min_length=2, max_length=200)
    environment: EnvironmentType
    repository_url: HttpUrl
    base_branch: str = Field(default="main", min_length=1, max_length=255)
    access_token: SecretStr | None = None


class GitHubDeploymentTargetTestResponse(BaseModel):
    status: Literal["SUCCESS"]
    target_id: str
    test_token: str
    expires_in_seconds: int
    repository_url: str
    base_branch: str
    authenticated: bool
    can_read: bool
    can_push: bool
    can_create_pull_request: bool


class SaveDeploymentTargetRequest(BaseModel):
    target_id: str
    test_token: str


class DeploymentTargetResponse(BaseModel):
    target_repository_id: int
    connection_name: str
    provider: Literal["GITHUB"]
    environment: EnvironmentType
    repository_url: str
    base_branch: str
    connection_status: str
    capabilities: dict[str, bool] = Field(default_factory=dict)
    created_at: datetime


class StartDeploymentRequest(BaseModel):
    repository_id: int
    etl_object_ids: list[int] = Field(min_length=1)
    validation_workflow_id: str = Field(min_length=1, max_length=100)
    target_repository_id: int
    base_branch: str | None = Field(default=None, max_length=255)
    repository_path: str = Field(default="migrations", min_length=1, max_length=500)
    branch_prefix: str = Field(default="neuflow", min_length=1, max_length=100)
    commit_message: str | None = Field(default=None, max_length=500)
    create_pull_request: bool = False
    pull_request_title: str | None = Field(default=None, max_length=300)
    pull_request_body: str | None = Field(default=None, max_length=4000)

class DeploymentWorkflowReference(BaseModel):
    etl_object_id: int
    mapping_name: str
    workflow_id: str
    branch_name: str


class StartDeploymentResponse(BaseModel):
    workflow_id: str
    workflow_ids: list[str] = Field(default_factory=list)
    migration_id: str
    repository_id: int
    status: Literal["QUEUED"]
    mapping_count: int
    deployments: list[DeploymentWorkflowReference] = Field(default_factory=list)
    message: str

class DeploymentMappingResponse(BaseModel):
    etl_object_id: int
    mapping_name: str
    migration_status: str
    branch_name: str | None = None
    commit_sha: str | None = None
    pull_request_url: str | None = None
    deployment_status: str | None = None


class ETLIngestionMethodResponse(BaseModel):
    method_code: Literal["POWERCENTER", "GITHUB", "XML_UPLOAD", "DSX_UPLOAD", "AB_INITIO_GRAPH_UPLOAD"]
    method_name: str
    description: str
    enabled: bool
    disabled_reason: str | None = None
    display_order: int = Field(ge=1)


class ETLProductResponse(BaseModel):
    product_code: Literal["INFORMATICA", "DATASTAGE", "AB_INITIO"]
    product_name: str
    description: str
    enabled: bool
    disabled_reason: str | None = None
    icon_key: str
    display_order: int = Field(ge=1)
    ingestion_methods: list[ETLIngestionMethodResponse] = Field(
        default_factory=list
    )


class ETLProductsResponse(BaseModel):
    products: list[ETLProductResponse] = Field(default_factory=list)


class HumanReviewResponse(BaseModel):
    id: int
    workflow_run_id: int
    migration_workflow_id: str | None = None
    etl_object_id: int | None = None
    stage: str
    reason_code: str
    status: str
    payload: dict[str, Any] = Field(default_factory=dict)
    reviewer: str | None = None
    comment: str | None = None
    decided_at: datetime | None = None
    created_at: datetime | None = None
    allowed_decisions: list[str] = Field(default_factory=list)


class HumanReviewDecisionRequest(BaseModel):
    decision: Literal["APPROVED", "REJECTED", "CHANGES_REQUESTED"]
    comment: str | None = Field(default=None, max_length=4000)


# Harness: every migration_status assignment is checked against the allowed
# transitions (mode from HARNESS_STATE_MACHINE_MODE; warn by default).
from etl_cc.harness import state_machine as _state_machine  # noqa: E402

_state_machine.install(
    ETLObjectETL,
    lambda: getattr(settings, "harness_state_machine_mode", "warn"),
)
