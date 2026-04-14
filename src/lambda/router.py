"""
Glue Job Router
Maps source types to their corresponding Glue job names.
Centralizes routing logic so Lambda stays thin.
"""

import logging
import os

logger = logging.getLogger(__name__)

# Map source type → Glue job name
# Job names match Terraform resource names in infrastructure/terraform/glue.tf
JOB_REGISTRY: dict[str, str] = {
    "sales": os.environ.get("GLUE_JOB_SALES", "etl-sales-transform"),
    "inventory": os.environ.get("GLUE_JOB_INVENTORY", "etl-inventory-transform"),
    "clickstream": os.environ.get("GLUE_JOB_CLICKSTREAM", "etl-clickstream-transform"),
}


class GlueJobRouter:
    def get_job_name(self, source_type: str) -> str:
        """Return the Glue job name for a given source type."""
        if source_type not in JOB_REGISTRY:
            raise ValueError(
                f"No Glue job registered for source type '{source_type}'. "
                f"Registered types: {list(JOB_REGISTRY.keys())}"
            )
        job_name = JOB_REGISTRY[source_type]
        logger.info(f"Routing source_type='{source_type}' to Glue job='{job_name}'")
        return job_name

    def list_supported_sources(self) -> list[str]:
        return list(JOB_REGISTRY.keys())
