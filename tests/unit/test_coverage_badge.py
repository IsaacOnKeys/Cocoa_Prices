"""Coverage badges must report measured values and reject empty/invalid results."""

import runpy
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
M = runpy.run_path(str(ROOT / 'scripts/development/coverage_badge.py'))


def test_svg_uses_measured_total_and_is_accessible():
    report = {'totals': {'percent_covered': 73.256, 'num_statements': 100}}
    svg = ET.fromstring(M['badge'](report))
    assert svg.attrib['aria-label'] == 'Python coverage: 73.3%'
    assert '#dfb317' in M['badge'](report)


@pytest.mark.parametrize('percent,statements', [(float('nan'), 10), (float('inf'), 10),
                                              (-1, 10), (101, 10), (0, 0)])
def test_badge_never_publishes_invalid_or_unmeasured_percentages(percent, statements):
    with pytest.raises(ValueError):
        M['badge']({'totals': {'percent_covered': percent, 'num_statements': statements}})
