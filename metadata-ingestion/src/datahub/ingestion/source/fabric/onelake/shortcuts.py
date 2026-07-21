import logging
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.fabric.common.urn_generator import make_onelake_urn
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.config import FabricOneLakeSourceConfig
from datahub.ingestion.source.fabric.onelake.constants import (
    FABRIC_SQL_DEFAULT_SCHEMA,
)
from datahub.ingestion.source.fabric.onelake.models import (
    FabricColumn,
    FabricShortcut,
    FabricWorkspace,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import (
    DatasetLineageTypeClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import SchemaFieldUrn

logger = logging.getLogger(__name__)


class ShortcutLineageExtractor:
    """Extracts lineage from OneLake shortcuts in a lakehouse."""

    def __init__(
        self,
        config: FabricOneLakeSourceConfig,
        report: FabricOneLakeSourceReport,
        client: OneLakeClient,
        normalizer: Callable[[str], str],
    ) -> None:
        self.config = config
        self.report = report
        self.client = client
        self._norm = normalizer

    def process_shortcuts(
        self,
        workspace: FabricWorkspace,
        item_id: str,
        schema_map: Dict[Tuple[str, str], List[FabricColumn]],
    ) -> Iterable[MetadataWorkUnit]:
        """Process shortcuts for a lakehouse and emit lineage edges.

        Only shortcuts with a supported target (currently OneLake) are processed.
        Unsupported target types (S3, ADLS, GCS, etc.) are counted and skipped.
        """
        try:
            shortcuts = list(self.client.list_shortcuts(workspace.id, item_id))
        except Exception as e:
            self.report.report_warning(
                title="Failed to List Shortcuts",
                message="Unable to retrieve shortcuts from lakehouse.",
                context=f"workspace={workspace.name}, item_id={item_id}",
                exc=e,
            )
            return

        for shortcut in shortcuts:
            upstream_urn = self._resolve_upstream_urn(shortcut)
            if not upstream_urn:
                self.report.report_shortcut_skipped()
                logger.debug(
                    f"Skipping shortcut '{shortcut.name}' (type={shortcut.target_type})"
                )
                continue

            self.report.report_shortcut_scanned()

            # Local path is composed from folder + name
            local_full_path = f"{shortcut.path}/{shortcut.name}"
            local_schema, local_table = self._parse_shortcut_path(
                local_full_path, shortcut.name
            )

            if not local_table:
                continue

            # Build downstream (shortcut) URN
            downstream_urn = make_onelake_urn(
                workspace_id=workspace.id,
                item_id=item_id,
                table_name=self._norm(local_table),
                schema_name=self._norm(local_schema),
                env=self.config.env,
                platform_instance=self.config.platform_instance,
            )

            # Build column-level lineage (1:1 pass-through) if schema is known
            fine_grained_lineages = self._build_shortcut_cll(
                upstream_urn, downstream_urn, local_schema, local_table, schema_map
            )

            upstream_lineage = UpstreamLineageClass(
                upstreams=[
                    UpstreamClass(
                        dataset=upstream_urn,
                        type=DatasetLineageTypeClass.COPY,
                    )
                ],
                fineGrainedLineages=fine_grained_lineages or None,
            )

            mcp = MetadataChangeProposalWrapper(
                entityUrn=downstream_urn,
                aspect=upstream_lineage,
            )
            yield mcp.as_workunit()

            logger.info(
                f"Emitted shortcut lineage: {shortcut.name} "
                f"({downstream_urn} <- {upstream_urn})"
            )

    def _resolve_upstream_urn(self, shortcut: FabricShortcut) -> Optional[str]:
        """Resolve the upstream dataset URN for a shortcut target.

        Returns None if the target type is unsupported or the target path
        cannot be resolved. Add new target types as elif branches here.
        """
        if shortcut.onelake_target:
            return self._resolve_onelake_upstream(shortcut)
        # Future: elif shortcut.adls_target: return self._resolve_adls_upstream(shortcut)
        return None

    def _resolve_onelake_upstream(self, shortcut: FabricShortcut) -> Optional[str]:
        """Resolve upstream URN for an internal OneLake shortcut."""
        target = shortcut.onelake_target
        if not target:
            return None

        # Only process shortcuts targeting Tables/ — shortcuts can also point to
        # Files/ which aren't tracked as datasets in DataHub.
        if not target.path or not target.path.lstrip("/").startswith("Tables/"):
            logger.debug(
                f"Skipping shortcut '{shortcut.name}': target path "
                f"'{target.path}' is not a table shortcut"
            )
            return None

        target_schema, target_table = self._parse_shortcut_path(
            target.path, shortcut.name
        )
        if not target_table:
            return None

        return make_onelake_urn(
            workspace_id=target.workspace_id,
            item_id=target.item_id,
            table_name=self._norm(target_table),
            schema_name=self._norm(target_schema),
            env=self.config.env,
            platform_instance=self.config.platform_instance,
        )

    def _parse_shortcut_path(self, path: str, shortcut_name: str) -> Tuple[str, str]:
        """Parse a shortcut path into (schema, table).

        Paths are formatted as:
        - "/Tables/schema/table" or "Tables/schema/table" (schemas-enabled)
        - "/Tables/table" or "Tables/table" (schemas-disabled, defaults to dbo)

        Returns:
            Tuple of (schema_name, table_name). schema_name defaults to
            FABRIC_SQL_DEFAULT_SCHEMA when not present in path.
        """
        normalized = path.lstrip("/")
        remainder = (
            normalized.removeprefix("Tables/")
            if normalized.startswith("Tables/")
            else normalized
        )

        parts = remainder.split("/")
        if len(parts) >= 2:
            return parts[0], parts[-1]
        elif len(parts) == 1 and parts[0]:
            return FABRIC_SQL_DEFAULT_SCHEMA, parts[0]
        else:
            logger.warning(
                f"Unable to parse shortcut path '{path}' for shortcut '{shortcut_name}'"
            )
            return FABRIC_SQL_DEFAULT_SCHEMA, ""

    def _build_shortcut_cll(
        self,
        upstream_urn: str,
        downstream_urn: str,
        local_schema: str,
        local_table: str,
        schema_map: Dict[Tuple[str, str], List[FabricColumn]],
    ) -> List[FineGrainedLineageClass]:
        """Build column-level lineage for a shortcut (1:1 pass-through).

        Returns an empty list if the local table's schema is not available.
        """
        columns = schema_map.get((local_schema, local_table), [])
        if not columns:
            return []

        fine_grained: List[FineGrainedLineageClass] = []
        for col in columns:
            col_name = self._norm(col.name)
            fine_grained.append(
                FineGrainedLineageClass(
                    upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                    downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                    upstreams=[SchemaFieldUrn(upstream_urn, col_name).urn()],
                    downstreams=[SchemaFieldUrn(downstream_urn, col_name).urn()],
                )
            )
        return fine_grained
