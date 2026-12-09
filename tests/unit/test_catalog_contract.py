"""Catalog guards reject unknown lineage, changed definitions and native schema drift."""

import json
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
M = runpy.run_path(str(ROOT / 'scripts/operations/curate_catalog.py'))


def test_declared_lineage_has_resolvable_inputs_and_current_definitions():
    catalog = M['load_catalog']()
    assets = catalog['assets']
    assert 'analytics_delivery.features.y' in assets['analytics_delivery.pred_hist_40d']['columns']['actual']['inputs']
    assert 'model:reviewed' in assets['analytics_delivery.forecast_40d']['columns']['forecast_cocoa_price']['inputs']
    assert 'USD per barrel' in assets['cocoa_related.brent_prices']['columns']['brent_price_eu']['description']


@pytest.mark.parametrize('damage', ['hash', 'reference', 'description'])
def test_catalog_cannot_claim_coverage_with_stale_or_incomplete_lineage(tmp_path, damage):
    catalog = M['load_catalog']()
    if damage == 'hash':
        first = next(iter(catalog['definitions']))
        catalog['definitions'][first] = '0' * 64
    else:
        column = next(iter(next(iter(catalog['assets'].values()))['columns'].values()))
        column['inputs' if damage == 'reference' else 'description'] = ['unknown.table.field'] if damage == 'reference' else ''
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    with pytest.raises(ValueError):
        M['load_catalog'](path)


def native(**changes):
    field = SimpleNamespace(name='value', field_type='FLOAT', mode='NULLABLE', fields=(), description='old')
    for name, value in changes.items():
        setattr(field, name, value)
    return SimpleNamespace(full_table_id='project:dataset.table', description='old', schema=[field])


def asset():
    return {'description': 'new', 'columns': {'value': {'type': 'FLOAT', 'mode': 'NULLABLE', 'description': 'new'}}}


def test_description_change_does_not_require_a_data_or_type_change():
    assert M['metadata_diff'](native(), asset()) == {'table_description': True, 'columns': ['value']}


@pytest.mark.parametrize('changes', [{'name': 'extra'}, {'field_type': 'STRING'}, {'mode': 'REQUIRED'}, {'fields': [object()]}])
def test_native_schema_drift_blocks_curation(changes):
    with pytest.raises(ValueError, match='drift'):
        M['metadata_diff'](native(**changes), asset())


def test_impact_tracing_handles_prior_release_cycles_and_model_roots():
    catalog = M['load_catalog']()
    result = M['trace_columns'](catalog, 'analytics_delivery.features.y', 'downstream')
    assert 'analytics_delivery.pred_hist_40d.actual' in result['related_columns']
    upstream = M['trace_columns'](catalog, 'cocoa_related.forecast_40d.forecast_cocoa_price')
    assert 'model:reviewed' in upstream['related_columns']


def test_unknown_column_cannot_produce_a_misleading_empty_lineage():
    with pytest.raises(ValueError, match='Unknown catalog column'):
        M['trace_columns'](M['load_catalog'](), 'unknown.table.column')
