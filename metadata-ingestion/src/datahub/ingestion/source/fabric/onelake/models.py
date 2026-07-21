"""Data models for Microsoft Fabric OneLake entities.

References:
- Workspace API: https://learn.microsoft.com/en-us/rest/api/fabric/workspaces
- Items API: https://learn.microsoft.com/en-us/rest/api/fabric/items
- Tables API: https://learn.microsoft.com/en-us/rest/api/fabric/tables
"""

from dataclasses import dataclass
from datetime import datetime
from typing import List, Literal, Optional


@dataclass
class FabricWorkspace:
    """Microsoft Fabric workspace metadata.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/workspaces/list
    """

    id: str
    name: str
    description: Optional[str] = None
    type: Optional[str] = None  # Workspace type
    capacity_id: Optional[str] = None


@dataclass
class FabricItem:
    """Base class for Fabric items (lakehouses, warehouses, etc.).

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/items/list
    """

    id: str
    name: str
    type: Literal["Lakehouse", "Warehouse"]  # Item type
    workspace_id: str
    description: Optional[str] = None


@dataclass
class FabricLakehouse(FabricItem):
    """Microsoft Fabric lakehouse metadata.

    Reference: https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-overview
    """

    pass


@dataclass
class FabricWarehouse(FabricItem):
    """Microsoft Fabric warehouse metadata.

    Reference: https://learn.microsoft.com/en-us/fabric/data-warehouse/warehouse-overview
    """

    pass


@dataclass
class FabricTable:
    """Microsoft Fabric table metadata.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/tables/list
    """

    name: str
    schema_name: str
    item_id: str  # Lakehouse or Warehouse ID
    workspace_id: str
    description: Optional[str] = None


@dataclass
class FabricColumn:
    """Microsoft Fabric table column metadata.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/tables/get-schema
    """

    name: str
    data_type: str
    is_nullable: bool
    ordinal_position: Optional[int] = None
    description: Optional[str] = None


@dataclass
class FabricView:
    """Microsoft Fabric view metadata, discovered via INFORMATION_SCHEMA.VIEWS.

    Reference: https://learn.microsoft.com/en-us/sql/relational-databases/system-information-schema-views/views-transact-sql
    """

    name: str
    schema_name: str
    item_id: str
    workspace_id: str
    view_definition: Optional[str] = None


@dataclass
class OneLakeShortcutTarget:
    """Target details for a OneLake shortcut."""

    workspace_id: str
    item_id: str
    path: str


@dataclass
class FabricShortcut:
    """Microsoft Fabric OneLake shortcut metadata.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/onelake-shortcuts/list-shortcuts
    """

    name: str
    path: str
    target_type: str
    is_shortcut_transform: bool = False
    onelake_target: Optional[OneLakeShortcutTarget] = None


@dataclass
class FabricTableSchema:
    """Complete schema for a Fabric table."""

    table: FabricTable
    columns: List[FabricColumn]


@dataclass
class FabricQueryInsightsRow:
    """A single row from `queryinsights.exec_requests_history`.

    Reference: https://learn.microsoft.com/en-us/sql/relational-databases/system-views/queryinsights-exec-requests-history-transact-sql?view=fabric
    """

    start_time: datetime
    statement_type: str
    status: str
    command: str
    login_name: Optional[str]
    row_count: Optional[int]
