"""Check native BigQuery descriptions and declared column lineage; apply metadata only with --apply."""

import argparse
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CATALOG = ROOT / 'data/catalog.json'


def load_catalog(path=CATALOG):
    catalog = json.loads(path.read_text(encoding='utf-8'))
    assets = catalog['assets']
    for source, expected in catalog['definitions'].items():
        canonical = (ROOT / source).read_bytes().replace(b'\r\n', b'\n')
        if hashlib.sha256(canonical).hexdigest() != expected:
            raise ValueError(f'Lineage needs review after definition change: {source}')
    for name, asset in assets.items():
        if not asset['description'].strip() or not asset['columns']:
            raise ValueError(f'Missing catalog description or columns: {name}')
        for field, column in asset['columns'].items():
            if not column['description'].strip() or not column['inputs']:
                raise ValueError(f'Missing column definition/lineage: {name}.{field}')
            for reference in column['inputs']:
                if reference in catalog['roots']:
                    continue
                parent, key = reference.rsplit('.', 1)
                if parent not in assets or key not in assets[parent]['columns']:
                    raise ValueError(f'Unknown lineage reference: {reference}')
    return catalog


def metadata_diff(table, asset):
    """Reject schema drift before preparing metadata; preserve every existing schema attribute."""
    expected = asset['columns']
    actual = {field.name: field for field in table.schema}
    if set(expected) != set(actual):
        raise ValueError(f'Schema drift: {table.full_table_id}')
    changes = []
    for name, field in actual.items():
        if field.field_type != expected[name]['type'] or field.mode != expected[name]['mode'] or field.fields:
            raise ValueError(f'Type/mode drift: {table.full_table_id}.{name}')
        if field.description != expected[name]['description']:
            changes.append(name)
    return {'table_description': table.description != asset['description'], 'columns': changes}


def trace_columns(catalog, column, direction='upstream'):
    edges = {f'{name}.{field}': spec['inputs'] for name, asset in catalog['assets'].items()
             for field, spec in asset['columns'].items()}
    if column not in edges and column not in catalog['roots']:
        raise ValueError(f'Unknown catalog column: {column}')
    if direction == 'downstream':
        reverse = {}
        for target, sources in edges.items():
            for source in sources:
                reverse.setdefault(source, []).append(target)
        edges = reverse
    found, pending = set(), [column]
    while pending:
        for neighbor in edges.get(pending.pop(), []):
            if neighbor not in found and neighbor != column:
                found.add(neighbor)
                pending.append(neighbor)
    return {'column': column, 'direction': direction, 'related_columns': sorted(found),
            'scope': catalog['scope']}


def curate(client, catalog, *, apply=False):
    from google.cloud.bigquery import SchemaField

    # Inspect the complete set before the first write. Each patch uses the fetched
    # table etag, so a concurrent modification fails rather than overwriting it.
    planned = []
    for name, asset in catalog['assets'].items():
        table = client.get_table(catalog['project'] + '.' + name, retry=None, timeout=20)
        planned.append((name, table, asset, metadata_diff(table, asset)))
    receipt = {'project': catalog['project'], 'applied': apply, 'assets': []}
    for name, table, asset, diff in planned:
        if apply and (diff['table_description'] or diff['columns']):
            table.description = asset['description']
            schema = []
            for field in table.schema:
                payload = field.to_api_repr()
                payload['description'] = asset['columns'][field.name]['description']
                schema.append(SchemaField.from_api_repr(payload))
            table.schema = schema
            client.update_table(table, ['description', 'schema'], retry=None, timeout=30)
            verified = client.get_table(table.reference, retry=None, timeout=20)
            remaining = metadata_diff(verified, asset)
            if remaining['table_description'] or remaining['columns']:
                raise ValueError(f'Metadata verification failed: {name}')
        receipt['assets'].append({'asset': name, **diff})
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--column', help='Trace declared lineage locally, without cloud authentication')
    parser.add_argument('--direction', choices=['upstream', 'downstream'], default='upstream')
    args = parser.parse_args()
    catalog = load_catalog()
    if args.column:
        if args.apply or args.output:
            parser.error('--column cannot be combined with --apply or --output')
        print(json.dumps(trace_columns(catalog, args.column, args.direction), indent=2))
        return
    if not args.output:
        parser.error('--output is required for native metadata checks')
    if args.output.exists():
        raise FileExistsError(args.output)
    from google.cloud import bigquery
    from google.oauth2.credentials import Credentials

    token = subprocess.run([shutil.which('gcloud.cmd') or shutil.which('gcloud'), 'auth',
                            'print-access-token', '--quiet'], capture_output=True, text=True, check=True, timeout=30)
    client = bigquery.Client(project=catalog['project'], location='europe-west3',
                             credentials=Credentials(token.stdout.strip()))
    result = curate(client, catalog, apply=args.apply)
    args.output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    changed = sum(row['table_description'] or bool(row['columns']) for row in result['assets'])
    print(json.dumps({'assets': len(result['assets']), 'assets_with_changes': changed, 'applied': args.apply}))
    if changed and not args.apply:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
