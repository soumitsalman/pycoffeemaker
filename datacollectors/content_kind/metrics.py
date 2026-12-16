"""CK-015: shared evaluation statistics for calibration and regression tooling."""
import math

def wilson(successes, count, z=1.96):
    if not count: return None
    p = successes / count
    denom = 1 + z*z/count
    center = (p + z*z/(2*count)) / denom
    margin = z * math.sqrt(p*(1-p)/count + z*z/(4*count*count)) / denom
    return [max(0, center-margin), min(1, center+margin)]



def label_metrics(counts, *, recall_intervals=False):
    """CK-015: identical label precision/recall arithmetic across both tools."""
    result = {}
    for key, c in sorted(counts.items(), key=lambda item: str(item[0])):
        item = dict(c)
        item.update(precision=c['correct']/c['assigned'] if c['assigned'] else None,
                    recall=c['correct']/c['expected'] if c['expected'] else None,
                    precision_interval_95=wilson(c['correct'],c['assigned']))
        if recall_intervals:
            item['recall_interval_95'] = wilson(c['correct'],c['expected'])
        result[key] = item
    return result

# CK-015: historical evaluation labels, not runtime kind constants.
LEGACY_LABELS = {'contract': 'procurement', 'procurement_notice': 'procurement', 'earnings_report': 'financial_report', 'press_release': 'announcement', 'official_statement': 'announcement', 'enforcement_action': 'legal_case', 'legislative_bill': 'legislation_and_regulation', 'legislative_proposal': 'legislation_and_regulation', 'enacted_law': 'legislation_and_regulation', 'regulation': 'legislation_and_regulation', 'rulemaking_notice': 'legislation_and_regulation', 'court_opinion': 'legal_case', 'lawsuit': 'legal_case', 'budget_document': 'government_report', 'legislative_record': 'legislation_and_regulation', 'hearing': 'legislation_and_regulation', 'research_paper': 'research', 'whitepaper': 'research', 'technical_documentation': 'documentation', 'product': 'offering', 'service': 'offering', 'software': 'repository', 'reference': 'documentation', 'code': 'repository', 'dataset': 'repository'}

def canonical_label(value):
    return LEGACY_LABELS.get(value, value)
