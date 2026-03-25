"""
BullsHightouchSync — custom Dagster component.

Subclasses the official HightouchSyncComponent from dagster-hightouch and adds
demo mode support. In demo mode, the sync is simulated without calling the
Hightouch API. In real mode, the official HightouchSyncComponent behaviour
(sync_and_poll + full metadata) is used.

YAML schema:

  type: chicago_bulls_analytics.components.BullsHightouchSync

  attributes:
    sync_id:    ht-sync-fans-001
    demo_mode:  true
    asset:
      key:        hightouch_fan_segments_to_crm
      group_name: activation
      kinds:      [hightouch, salesforce]
      deps:
        - ["marts", "fct_fan_segments"]
      description: "Push fan segments to Salesforce"

Resources required
------------------
  hightouch — only required when demo_mode: false. In demo mode build_defs()
              returns an asset with no ``hightouch`` parameter so Dagster never
              injects it. The resource key must still be registered in
              resources.py so it is available when switching to production.
"""
import random

import dagster as dg
from dagster.components import ComponentLoadContext
from dagster_hightouch import HightouchSyncComponent


class BullsHightouchSync(HightouchSyncComponent):
    """HightouchSyncComponent with demo mode support.

    In demo mode (``demo_mode: true``) no Hightouch API key or Salesforce
    credentials are required.  The asset is materialised with simulated
    metadata that mirrors what the real sync would emit.

    In real mode (``demo_mode: false``) the official ``HightouchSyncComponent``
    implementation is used: it calls the Hightouch API, polls for completion,
    and reports the full sync metadata.
    """

    demo_mode: bool = True

    def build_defs(self, context: ComponentLoadContext) -> dg.Definitions:
        if not self.demo_mode:
            return super().build_defs(context)

        asset_key_str = "_".join(self.asset.key.path)
        function_name = f"hightouch_sync_{asset_key_str}"

        @dg.multi_asset(name=function_name, specs=[self.asset])
        def _demo_assets(context: dg.AssetExecutionContext):
            rows = random.randint(100, 2_000)
            context.log.info("[DEMO] Hightouch sync %s → %d records", self.sync_id, rows)
            yield dg.MaterializeResult(
                asset_key=self.asset.key,
                metadata={
                    "sync_id": dg.MetadataValue.text(self.sync_id),
                    "sync_details": dg.MetadataValue.json(
                        {"id": self.sync_id, "status": "SUCCESS"}
                    ),
                    "sync_run_details": dg.MetadataValue.json(
                        {"completionRatio": 1.0, "querySize": rows, "failedRows": {}}
                    ),
                    "total_failed_rows": dg.MetadataValue.int(0),
                    "failed_adds": dg.MetadataValue.int(0),
                    "failed_changes": dg.MetadataValue.int(0),
                    "failed_removes": dg.MetadataValue.int(0),
                    "destination_details": dg.MetadataValue.json({}),
                    "query_size": dg.MetadataValue.int(rows),
                    "completion_ratio": dg.MetadataValue.float(1.0),
                    "failed_rows": dg.MetadataValue.int(0),
                    "demo_mode": dg.MetadataValue.bool(True),
                },
            )

        return dg.Definitions(assets=[_demo_assets])
