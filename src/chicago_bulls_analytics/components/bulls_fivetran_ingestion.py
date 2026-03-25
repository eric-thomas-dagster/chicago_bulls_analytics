"""
BullsFivetranIngestion — custom Dagster component.

Subclasses the official FivetranAccountComponent from dagster-fivetran and adds
demo mode support. In demo mode, workspace state fetching is skipped and mock
data is generated and written directly to the local DuckDB warehouse. In real
mode, the official FivetranAccountComponent behaviour (workspace discovery,
connector sync-and-poll, state caching) is used.

YAML schema:

  type: chicago_bulls_analytics.components.BullsFivetranIngestion

  attributes:
    demo_mode: true
    workspace:
      account_id: "{{ env.FIVETRAN_ACCOUNT_ID }}"
      api_key:    "{{ env.FIVETRAN_API_KEY }}"
      api_secret: "{{ env.FIVETRAN_API_SECRET }}"
    connector_selector:
      by_name:
        - salesforce_crm
    # Demo mode fields:
    feed_name:        salesforce_contacts   # selects mock data generator
    warehouse_table:  salesforce_contacts
    warehouse_schema: raw
    demo_assets:
      - key:        "raw/salesforce_contacts"
        group_name: ingestion
        kinds:      [fivetran, snowflake]
        description: "Salesforce CRM contacts via Fivetran"

Resources required
------------------
  warehouse — required in ALL modes. Demo mode generates mock data and writes
              it to DuckDB via ``warehouse.write_table()``. Real mode lets the
              official FivetranAccountComponent handle the write.
"""
import dagster as dg
from dagster.components import ComponentLoadContext, ResolvedAssetSpec
from dagster.components.utils.defs_state import DefsStateConfig
from dagster_fivetran import FivetranAccountComponent

from chicago_bulls_analytics import mock_data as md
from chicago_bulls_analytics.resources import BullsWarehouseResource

_MOCK_GENERATORS = {
    "salesforce_contacts": lambda: md.salesforce_contacts(n=500),
    "ticketmaster_transactions": lambda: md.ticketmaster_transactions(),
}


class BullsFivetranIngestion(FivetranAccountComponent):
    """FivetranAccountComponent with demo mode support.

    In demo mode (``demo_mode: true``) no Fivetran API credentials or warehouse
    credentials are required.  Mock data is generated for the configured
    ``feed_name`` and written to the local DuckDB warehouse.

    In real mode (``demo_mode: false``) the official ``FivetranAccountComponent``
    implementation is used: it fetches workspace state from Fivetran, discovers
    all connector tables, triggers syncs, and polls for completion.
    """

    demo_mode: bool = True
    feed_name: str = ""
    warehouse_table: str = ""
    warehouse_schema: str = "raw"
    demo_assets: list[ResolvedAssetSpec] = []

    @property
    def defs_state_config(self) -> DefsStateConfig:
        # Give each component instance a unique state key in demo mode so that
        # two BullsFivetranIngestion components sharing the same Fivetran account
        # don't overwrite each other's cached state.
        if self.demo_mode and self.demo_assets:
            key = f"BullsFivetranIngestion[{'_'.join(self.demo_assets[0].key.path)}]"
            return DefsStateConfig.from_args(self.defs_state, default_key=key)
        return super().defs_state_config

    def build_defs(self, context: ComponentLoadContext) -> dg.Definitions:
        if not self.demo_mode:
            return super().build_defs(context)

        if not self.demo_assets:
            return dg.Definitions()

        mock_gen = _MOCK_GENERATORS.get(self.feed_name)
        if mock_gen is None:
            raise ValueError(f"No mock generator registered for feed_name='{self.feed_name}'")

        first_key = "_".join(self.demo_assets[0].key.path)
        func_name = f"fivetran_{first_key}"
        specs = self.demo_assets
        warehouse_table = self.warehouse_table
        warehouse_schema = self.warehouse_schema
        feed_name = self.feed_name

        @dg.multi_asset(name=func_name, specs=specs, can_subset=True)
        def _demo_asset(
            context: dg.AssetExecutionContext, warehouse: BullsWarehouseResource
        ):
            df = mock_gen()
            context.log.info("[DEMO] Fivetran %s → %d rows", feed_name, len(df))
            rows = warehouse.write_table(df, warehouse_table, schema=warehouse_schema)
            schema = dg.TableSchema(columns=[
                dg.TableColumn(name=col, type={
                    "int64": "int", "float64": "float", "object": "string",
                    "bool": "boolean", "datetime64[ns]": "timestamp",
                }.get(str(df[col].dtype), str(df[col].dtype)))
                for col in df.columns
            ])
            for spec in specs:
                if spec.key in context.selected_asset_keys:
                    yield dg.MaterializeResult(
                        asset_key=spec.key,
                        metadata={
                            "row_count": dg.MetadataValue.int(rows),
                            "dagster/column_schema": dg.MetadataValue.table_schema(schema),
                            "rows_synced": dg.MetadataValue.int(rows),
                            "fivetran_status": dg.MetadataValue.text("succeeded"),
                            "demo_mode": dg.MetadataValue.bool(True),
                        },
                    )

        return dg.Definitions(assets=[_demo_asset])
