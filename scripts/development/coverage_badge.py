"""Render a repository-hosted coverage badge from coverage.py's measured totals."""

import argparse
import json
import math
import os
from pathlib import Path


def badge(report):
    total = report['totals']
    percent = float(total['percent_covered'])
    if not math.isfinite(percent) or not 0 <= percent <= 100 or total['num_statements'] <= 0:
        raise ValueError('Coverage report must contain measured statements and a valid percentage')
    value = f'{percent:.1f}%'
    color = next(color for minimum, color in [(90, '#4c1'), (80, '#97ca00'), (70, '#dfb317'),
                                               (60, '#fe7d37'), (0, '#e05d44')] if percent >= minimum)
    return f'''<svg xmlns="http://www.w3.org/2000/svg" width="172" height="20"
 role="img" aria-label="Python coverage: {value}">
 <title>Python coverage: {value}</title>
 <rect width="108" height="20" fill="#555"/>
 <rect x="108" width="64" height="20" fill="{color}"/>
 <g fill="#fff" text-anchor="middle" font-family="Verdana, sans-serif" font-size="11">
  <text x="54" y="14">python coverage</text><text x="140" y="14">{value}</text>
 </g>
</svg>
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, default=Path('.build/coverage/coverage.json'))
    parser.add_argument('--output', type=Path, default=Path('.build/coverage/coverage.svg'))
    args = parser.parse_args()
    report = json.loads(args.report.read_text(encoding='utf-8'))
    svg = badge(report)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(svg, encoding='utf-8')
    totals = report['totals']
    summary = (f"Python coverage: **{totals['percent_covered']:.1f}%** (statements and branches).\n\n"
               f"- Lines: {totals['covered_lines']}/{totals['num_statements']}\n"
               f"- Branches: {totals['covered_branches']}/{totals['num_branches']}\n\n"
               'Scope: credential-free unit tests and real local Beam graphs over functions, Airflow DAGs, pipelines and scripts. '
               'SQL, Terraform, native Airflow and live cloud validation are separate checks. '
               'Download the coverage-report artifact for file-level HTML, XML and JSON reports.\n')
    if os.environ.get('GITHUB_STEP_SUMMARY'):
        with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a', encoding='utf-8') as output:
            output.write(summary)
    print(summary)


if __name__ == '__main__':
    main()
