"""Analytic check for Stage 3: probability that a majority of replicas sit in sites that are up.
Sites fail independently (stationary P(down) = q_site); temporal correlation changes how long
outages last but NOT this stationary probability."""
import itertools


def quorum_prob(placement, q_site):
    """placement: replicas per site, e.g. [3, 1, 1]. Sum over every up/down pattern of the sites."""
    n, u, total = sum(placement), 1 - q_site, 0.0
    for up in itertools.product([0, 1], repeat=len(placement)):
        p = 1.0
        for x in up:
            p *= u if x else q_site                       # probability of this pattern
        if sum(r for r, x in zip(placement, up) if x) > n / 2:   # replicas still reachable form a majority
            total += p
    return total