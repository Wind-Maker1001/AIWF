from __future__ import annotations


# Glue only forwards Rust's structured workflow-validation errors. It does
# not load or interpret node configuration contracts.
NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY = (
    "contracts/desktop/node_config_validation_errors.v1.json"
)


__all__ = ["NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY"]
