"""Seeded outage schedules: independent, bursty (Gilbert-Elliott) and site-level.
All three give the SAME long-run link availability; only the pattern differs."""
import numpy as np


def chain(rng, n, q, rho):
    """Two-state Markov chain, True = down.
    Stationary P(down) = q, lag-1 autocorrelation = rho (Gilbert 1960; Elliott 1963).
    p_ud = q(1-rho), p_du = (1-q)(1-rho). rho=0 gives independent (Bernoulli) epochs."""
    p_ud, p_du = q * (1 - rho), (1 - q) * (1 - rho)
    s = np.empty(n, bool)
    s[0] = rng.random() < q                    # start in the stationary distribution
    u = rng.random(n)
    for t in range(1, n):
        s[t] = (u[t] >= p_du) if s[t - 1] else (u[t] < p_ud)
    return s


def schedule(seed, n_epochs, sites, avail, rho, kappa):
    """sites: {replica: site}. A link (a,b) is down if its own fault OR a fault of either end's site.
    Matched availability: (1-q_link) * (1-q_site)^2 = avail, with
      q_site = 1 - avail**(kappa/2),  q_link = 1 - avail**(1-kappa).
    kappa=0 -> no site faults; kappa=1 -> all downtime comes from site faults.
    Returns (link_down {(a,b): bool[n_epochs]}, site_down {site: bool[n_epochs]})."""
    q_site, q_link = 1 - avail ** (kappa / 2), 1 - avail ** (1 - kappa)
    rng = np.random.default_rng(seed)
    ids = sorted(sites)
    links = {(a, b): chain(rng, n_epochs, q_link, rho) for i, a in enumerate(ids) for b in ids[i + 1:]}
    site_down = {s: chain(rng, n_epochs, q_site, rho) for s in sorted(set(sites.values()))}
    return links, site_down