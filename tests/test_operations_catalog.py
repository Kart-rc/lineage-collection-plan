"""Operational catalog input boundaries, separate from frozen fixture evidence."""
import json

import pytest
import yaml

from lineage.catalog import Catalog
from lineage.operations import CatalogInputError, catalog_bundle_hash, load_bound_catalog


def bundle(tmp_path, document=None):
    path = tmp_path / "catalog.yaml"
    contracts = tmp_path / "contracts"
    contracts.mkdir(exist_ok=True)
    path.write_text(yaml.safe_dump(document or {"services": {"frontend": {"owner": "team-web", "criticality": "critical", "tier": 3}}}))
    binding = tmp_path / "binding.json"
    binding.write_text(json.dumps({"commit": "a" * 40, "bundleHash": catalog_bundle_hash(path, contracts)}))
    return path, contracts, binding


def test_verified_bundle_uses_service_criticality(tmp_path):
    path, contracts, binding = bundle(tmp_path)
    catalog, revision = load_bound_catalog(path, contracts, binding)
    assert catalog.attributes("svc://otel-demo/frontend") == {"owner": "team-web", "tier": 1, "personal": False}
    assert revision["commit"] == "a" * 40


def test_changed_catalog_and_missing_contract_directory_fail_closed(tmp_path):
    path, contracts, binding = bundle(tmp_path)
    path.write_text(path.read_text().replace("team-web", "team-new"))
    with pytest.raises(CatalogInputError):
        load_bound_catalog(path, contracts, binding)
    contracts.rmdir()
    with pytest.raises(CatalogInputError):
        load_bound_catalog(path, contracts, binding)


def test_duplicate_yaml_owner_is_rejected_even_when_hash_matches(tmp_path):
    path, contracts, binding = bundle(tmp_path)
    path.write_text("services:\n  frontend: {owner: team-web, owner: team-other, criticality: critical}\n")
    binding.write_text(json.dumps({"commit": "a" * 40, "bundleHash": catalog_bundle_hash(path, contracts)}))
    with pytest.raises(CatalogInputError):
        load_bound_catalog(path, contracts, binding)


@pytest.mark.parametrize("row", [{"owner": 1, "tier": 1}, {"owner": "team-web", "tier": True},
                                 {"owner": "team-web", "tier": 4}, {"owner": "team-web\nsecret", "tier": 1}])
def test_invalid_ownership_metadata_is_not_accepted(row):
    with pytest.raises(ValueError):
        Catalog(document={"datasets": {"kafka://otel-demo/orders": row}}, contract_documents=[])


def test_contract_fields_include_all_personal_descendants():
    catalog = Catalog()
    assert len(catalog.fields) == 37
    assert len(catalog.personal) == 9
    assert catalog.personal <= catalog.fields
