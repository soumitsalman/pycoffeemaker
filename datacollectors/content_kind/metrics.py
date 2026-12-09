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
    for key, c in sorted(counts.items()):
        item = dict(c)
        item.update(precision=c['correct']/c['assigned'] if c['assigned'] else None,
                    recall=c['correct']/c['expected'] if c['expected'] else None,
                    precision_interval_95=wilson(c['correct'],c['assigned']))
        if recall_intervals:
            item['recall_interval_95'] = wilson(c['correct'],c['expected'])
        result[key] = item
    return result
