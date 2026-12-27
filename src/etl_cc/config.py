# """Application configuration for ETL CC."""

# from functools import lru_cache
# from pathlib import Path
# from urllib.parse import quote_plus
# from pydantic_settings import BaseSettings, SettingsConfigDict

# PROJECT_ROOT = Path(__file__).resolve().parents[2]


# class Settings(BaseSettings):
#     app_name: str = "ETL Migration Command Center"
#     app_env: str = "local"
#     api_prefix: str = "/api/v1"
#     pg_host: str
#     pg_port: int = 5432
#     pg_db: str
#     pg_user: str
#     pg_password: str
#     pg_schema: str = "demooc28"
#     etl_credential_encryption_key: str
#     etl_credential_key_version: str = "v1"
#     connection_test_ttl_seconds: int = 300
#     informatica_pmrep_path: str = "pmrep"
#     informatica_command_timeout_seconds: int = 120
#     informatica_export_directory: str = "runtime_exports"
#     worker_poll_seconds: float = 2.0
#     source_snapshot_ttl_seconds: int = 1800
#     max_source_upload_bytes: int = 26214400
#     max_xml_upload_bytes: int = 26214400

#     # Multi-XML, workflow, session, and worklet package upload.
#     xml_package_max_files: int = 100
#     xml_package_max_file_bytes: int = 26214400
#     xml_package_max_total_bytes: int = 104857600
#     xml_package_allow_zip: bool = True
#     memory_workspace_root: str = "/dev/shm/etl_cc"

#     # Discovery capability flags exposed by GET /etl-products.
#     enable_informatica: bool = True
#     enable_informatica_powercenter: bool = True
#     enable_informatica_github: bool = True
#     enable_informatica_xml_upload: bool = True
#     enable_datastage: bool = False
#     enable_ab_initio: bool = True

#     azure_tenant_id: str
#     azure_client_id: str
#     azure_client_secret: str
#     azure_keyvault_url: str
#     azure_keyvault_secret_name: str = "openai-key"
#     openai_model: str = "gpt-4o"
#     openai_temperature: float = 0.1
#     openai_timeout_seconds: float = 120.0
#     openai_max_output_tokens: int | None = None

#     # --- GLiNER Configuration ---
#     enable_gliner: bool = True
#     gliner_model: str = "fastino/GLiNER2.5-Decide"
#     gliner_auto_convert_threshold: float = 0.90

#     artifact_directory_name: str = "runtime_artifacts"
#     rag_max_items: int = 8

#     artifact_directory_name: str = "runtime_artifacts"
#     rag_max_items: int = 8
#     rag_embedding_deployment: str = "text-embedding-3-small"
#     rag_embedding_dimensions: int = 1536
#     rag_candidate_count: int = 30
#     rag_min_vector_similarity: float = 0.50
#     rag_min_similarity: float = 0.65
#     rag_vector_weight: float = 0.70
#     rag_metadata_weight: float = 0.30
#     rag_embedding_batch_size: int = 50
#     conversion_max_attempts: int = 2
#     validation_test_timeout_seconds: int = 120
#     minimum_functional_parity: float = 0.95
#     validation_confidence_threshold: float = 0.60
#     validation_upload_max_bytes: int = 104857600
#     validation_upload_max_rows: int = 100000
#     # Optional Discovery economics baselines. Economics remain NOT_CONFIGURED
#     # until all six values are supplied through the environment.
#     discovery_low_manual_hours: float | None = None
#     discovery_medium_manual_hours: float | None = None
#     discovery_high_manual_hours: float | None = None
#     discovery_very_high_manual_hours: float | None = None
#     discovery_hourly_labor_cost: float | None = None
#     discovery_automation_savings_percentage: float | None = None

#     synthetic_validation_max_scenarios: int = 30
#     synthetic_validation_max_rows: int = 10000
#     validation_simulation_default_rows: int = 1000
#     validation_simulation_max_rows: int = 10000
#     validation_database_row_limit: int = 10000
#     validation_database_timeout_seconds: int = 60

#     git_deployment_repository_path: str = "migrations"
#     git_deployment_branch_prefix: str = "neuflow"
#     git_command_timeout_seconds: int = 180
#     github_api_timeout_seconds: float = 30.0
#     deployment_max_attempts: int = 1
#     auto_deploy_after_validation: bool = True
#     git_deployment_repository_url: str | None = None
#     git_deployment_base_branch: str = "main"
#     git_deployment_create_pull_request: bool = False
#     git_deployment_access_token: str | None = None
#     model_config = SettingsConfigDict(
#         env_file=PROJECT_ROOT / ".env",
#         env_file_encoding="utf-8",
#         case_sensitive=False,
#         extra="ignore",
#     )

#     @property
#     def database_url(self) -> str:
#         return (
#             f"postgresql+asyncpg://{quote_plus(self.pg_user)}:{quote_plus(self.pg_password)}"
#             f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
#         )

#     @property
#     def project_root(self) -> Path:
#         return PROJECT_ROOT

#     @property
#     def artifact_directory(self) -> Path:
#         path = Path(self.artifact_directory_name)
#         return path if path.is_absolute() else PROJECT_ROOT / path

#     @property
#     def export_directory(self) -> Path:
#         path = Path(self.informatica_export_directory)
#         return path if path.is_absolute() else PROJECT_ROOT / path


# @lru_cache
# def get_settings() -> Settings:
#     return Settings()


# settings = get_settings()





"""Application configuration for ETL CC."""

from functools import lru_cache
from pathlib import Path
from urllib.parse import quote_plus
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    app_name: str = "ETL Migration Command Center"
    app_env: str = "local"
    api_prefix: str = "/api/v1"
    pg_host: str
    pg_port: int = 5432
    pg_db: str
    pg_user: str
    pg_password: str
    pg_schema: str = "demooc28"
    etl_credential_encryption_key: str
    etl_credential_key_version: str = "v1"
    connection_test_ttl_seconds: int = 300
    informatica_pmrep_path: str = "pmrep"
    informatica_command_timeout_seconds: int = 120
    informatica_export_directory: str = "runtime_exports"
    worker_poll_seconds: float = 2.0
    source_snapshot_ttl_seconds: int = 1800
    max_source_upload_bytes: int = 26214400
    max_xml_upload_bytes: int = 26214400

    # Multi-XML, workflow, session, and worklet package upload.
    xml_package_max_files: int = 100
    xml_package_max_file_bytes: int = 26214400
    xml_package_max_total_bytes: int = 104857600
    xml_package_allow_zip: bool = True
    memory_workspace_root: str = "/dev/shm/etl_cc"

    # Discovery capability flags exposed by GET /etl-products.
    enable_informatica: bool = True
    enable_informatica_powercenter: bool = True
    enable_informatica_github: bool = True
    enable_informatica_xml_upload: bool = True
    enable_datastage: bool = True   
    enable_ab_initio: bool = True

    azure_tenant_id: str
    azure_client_id: str
    azure_client_secret: str
    azure_keyvault_url: str
    azure_keyvault_secret_name: str = "openai-key"
    openai_model: str = "gpt-4o"
    openai_temperature: float = 0.1
    openai_timeout_seconds: float = 120.0
    openai_max_output_tokens: int | None = None

    # --- GLiNER Configuration ---
    enable_gliner: bool = False
    gliner_model: str = "fastino/GLiNER2.5-Decide"
    gliner_auto_convert_threshold: float = 0.90
    # Added: the model runs as a small service on the Linux server and is
    # reached through an SSH tunnel (laptop port 8100 -> server port 4053).
    gliner_service_url: str = "http://127.0.0.1:8100"
    gliner_timeout_seconds: float = 30.0
    # When false, discovery and validation GLiNER uncertainty gates are enforced.
    gliner_shadow_mode: bool = False

    artifact_directory_name: str = "runtime_artifacts"
    rag_max_items: int = 8

    artifact_directory_name: str = "runtime_artifacts"
    rag_max_items: int = 8
    rag_embedding_deployment: str = "text-embedding-3-small"
    rag_embedding_dimensions: int = 1536
    rag_candidate_count: int = 30
    rag_min_vector_similarity: float = 0.50
    rag_min_similarity: float = 0.65
    rag_vector_weight: float = 0.70
    rag_metadata_weight: float = 0.30
    rag_embedding_batch_size: int = 50
    conversion_max_attempts: int = 2

    # Harness: context management (see etl_cc.harness.context_builder).
    # Token budget for one conversion prompt (system + evidence). GPT-4o has a
    # 128k window; the default leaves room for the structured output.
    harness_context_budget_tokens: int = 100000
    # Cap for critique/contract feedback in a prompt; oldest items go first.
    harness_feedback_max_tokens: int = 6000
    # Harness: memory management (see etl_cc.harness.memory).
    # Feed earlier workflows' failures for the same mapping into re-conversions.
    # Off by default because it changes the conversion prompt.
    harness_episodic_memory_enabled: bool = False
    harness_history_max_items: int = 5
    harness_history_max_tokens: int = 2000
    # Attempts kept per mapping in workflow memory (scope_payload).
    harness_memory_max_entries: int = 20
    # Harness: housekeeping inside the orchestrator loop. 0 disables a purge.
    harness_housekeeping_interval_seconds: int = 3600
    harness_workspace_retention_seconds: int = 86400
    harness_validation_dataset_retention_seconds: int = 0

    # Harness: deterministic controls. warn | enforce | off for illegal
    # migration_status transitions (see etl_cc.harness.state_machine).
    harness_state_machine_mode: str = "warn"
    # Harness: feedback loop. Validation-failure repair conversions per
    # mapping per migration; 0 keeps today's behaviour (fail immediately).
    harness_max_repair_iterations: int = 0
    # Harness: human in the loop. When true, critique rejections and
    # unrepairable validation failures pause for a review instead of failing.
    hitl_enabled: bool = False
    # Pending reviews older than this are reported as SLA breaches.
    hitl_review_sla_seconds: int = 86400
    # Harness: observability.
    harness_heartbeat_interval_seconds: int = 30
    harness_heartbeat_stale_seconds: int = 180
    # RUNNING stage jobs older than this are failed by the reaper; 0 disables.
    harness_stuck_job_seconds: int = 21600

    validation_test_timeout_seconds: int = 300
    minimum_functional_parity: float = 0.50
    validation_upload_directory_name: str = "runtime_validation_uploads"
    validation_confidence_threshold: float = 0.60
    validation_upload_max_bytes: int = 104857600
    validation_upload_max_rows: int = 100000
    # Optional Discovery economics baselines. Economics remain NOT_CONFIGURED
    # until all six values are supplied through the environment.
    discovery_low_manual_hours: float | None = None
    discovery_medium_manual_hours: float | None = None
    discovery_high_manual_hours: float | None = None
    discovery_very_high_manual_hours: float | None = None
    discovery_hourly_labor_cost: float | None = None
    discovery_automation_savings_percentage: float | None = None

    synthetic_validation_max_scenarios: int = 30
    synthetic_validation_max_rows: int = 10000
    validation_simulation_default_rows: int = 1000
    validation_simulation_max_rows: int = 10000
    validation_database_row_limit: int = 10000
    validation_database_timeout_seconds: int = 60

    git_deployment_repository_path: str = "migrations"
    git_deployment_branch_prefix: str = "neuflow"
    git_command_timeout_seconds: int = 180
    github_api_timeout_seconds: float = 30.0
    deployment_max_attempts: int = 1
    auto_deploy_after_validation: bool = True
    git_deployment_repository_url: str | None = None
    git_deployment_base_branch: str = "main"
    git_deployment_create_pull_request: bool = False
    git_deployment_access_token: str | None = None
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+asyncpg://{quote_plus(self.pg_user)}:{quote_plus(self.pg_password)}"
            f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
        )

    @property
    def project_root(self) -> Path:
        return PROJECT_ROOT

    @property
    def artifact_directory(self) -> Path:
        path = Path(self.artifact_directory_name)
        return path if path.is_absolute() else PROJECT_ROOT / path

    @property
    def export_directory(self) -> Path:
        path = Path(self.informatica_export_directory)
        return path if path.is_absolute() else PROJECT_ROOT / path


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()