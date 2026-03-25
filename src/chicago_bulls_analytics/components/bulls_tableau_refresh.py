"""
BullsTableauRefresh — custom Dagster component.

Subclasses the official TableauComponent from dagster-tableau and adds demo
mode support.  In demo mode, workspace state fetching is skipped entirely and
assets are built directly from the ``demo_assets`` list defined in YAML.
In real mode, the official TableauComponent behaviour (workspace discovery,
state caching, refresh orchestration) is used.

YAML schema:

  type: chicago_bulls_analytics.components.BullsTableauRefresh

  attributes:
    demo_mode: true
    workspace:
      type: cloud
      connected_app_client_id: "{{ env.TABLEAU_CLIENT_ID }}"
      connected_app_secret_id:  "{{ env.TABLEAU_SECRET_ID }}"
      connected_app_secret_value: "{{ env.TABLEAU_SECRET_VALUE }}"
      username:   "{{ env.TABLEAU_USERNAME }}"
      site_name:  chicagobulls
    tableau_selector:
      workbooks:
        ids:
          - game-perf-ds-001
    enable_published_datasource_refresh: true
    demo_assets:
      - key:        tableau_game_performance
        group_name: activation
        kinds:      [tableau]
        deps:
          - ["marts", "fct_game_stats"]
        description: "Refresh the Game Performance Tableau datasource"
"""
import random
from dataclasses import dataclass, field

import dagster as dg
from dagster.components import ComponentLoadContext, ResolvedAssetSpec
from dagster.components.utils.defs_state import DefsStateConfig, DefsStateConfigArgs
from dagster_tableau import TableauComponent


@dataclass
class BullsTableauRefresh(TableauComponent):
    """TableauComponent with demo mode support.

    In demo mode (``demo_mode: true``) no Tableau credentials are required.
    Workbooks listed in ``demo_assets`` are materialised with simulated refresh
    metadata.

    In real mode (``demo_mode: false``) the official ``TableauComponent``
    implementation is used: it fetches live workspace state, discovers all
    sheets, dashboards and datasources, and orchestrates datasource refreshes.
    """

    demo_mode: bool = False
    demo_assets: list[ResolvedAssetSpec] = field(default_factory=list)

    @property
    def defs_state_config(self) -> DefsStateConfig:
        # In demo mode use the first asset key so that each component instance
        # gets a unique state key even when they share the same workspace
        # site_name.  In real mode fall through to the parent's key.
        if self.demo_mode and self.demo_assets:
            key = f"BullsTableauRefresh[{'_'.join(self.demo_assets[0].key.path)}]"
            return DefsStateConfig.from_args(self.defs_state, default_key=key)
        return super().defs_state_config

    def build_defs(self, context: ComponentLoadContext) -> dg.Definitions:
        if not self.demo_mode:
            return super().build_defs(context)

        if not self.demo_assets:
            return dg.Definitions()

        first_key = "_".join(self.demo_assets[0].key.path)
        func_name = f"tableau_refresh_{first_key}"

        @dg.multi_asset(name=func_name, specs=self.demo_assets, can_subset=True)
        def _demo_refresh(context: dg.AssetExecutionContext):
            for spec in self.demo_assets:
                if spec.key in context.selected_asset_keys:
                    duration_s = round(random.uniform(2.0, 8.0), 1)
                    context.log.info(
                        "[DEMO] Tableau refresh %s → %.1fs", spec.key, duration_s
                    )
                    yield dg.MaterializeResult(
                        asset_key=spec.key,
                        metadata={
                            "tableau_status": dg.MetadataValue.text("RefreshSucceeded"),
                            "duration_s": dg.MetadataValue.float(duration_s),
                            "demo_mode": dg.MetadataValue.bool(True),
                        },
                    )

        return dg.Definitions(assets=[_demo_refresh])
