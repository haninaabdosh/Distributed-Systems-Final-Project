# generates seeded outage schedules for the Raft experiments.
#
# There are three outage patterns:
# 1. independent outages (Bernoulli)
# 2. bursty outages (Gilbert-Elliott / two-state Markov chain)
# 3. site-level outages, where a whole site's replicas can go down together
#
# All patterns are configured to have the same long-run link availability.
# What changes is the timing and grouping of failures, not the target availability.
import numpy as np


def chain(rng, n, q, rho):
    # Generate a two-state Markov chain.
    # True means the component is DOWN; False means it is UP.
    #
    # q is the target long-run probability of being down.
    # rho controls how correlated consecutive epochs are:
    # - rho = 0: independent outage decisions at every epoch
    # - larger rho: outages tend to persist in bursts, and recovery is also more clustered
    #
    # The transition probabilities are chosen so the stationary probability of DOWN
    # remains q while the lag-1 autocorrelation is rho.
    p_ud, p_du = q * (1 - rho), (1 - q) * (1 - rho)

    # Allocate one boolean state for each epoch.
    s = np.empty(n, bool)

    # Start directly from the stationary distribution.
    # This avoids introducing an artificial startup period where the outage probability
    # gradually approaches its long-run value.
    s[0] = rng.random() < q

    # Pre-generate random values for each epoch.
    # Using the same RNG makes the schedule reproducible from its seed.
    u = rng.random(n)

    for t in range(1, n):
        # If the previous epoch was DOWN:
        # stay DOWN unless the random value falls below p_du.
        #
        # If the previous epoch was UP:
        # switch to DOWN when the random value falls below p_ud.
        #
        # This is what creates the bursty behavior when rho > 0:
        # the probability of changing state becomes smaller, so the current state
        # tends to persist across multiple consecutive epochs.
        s[t] = (u[t] >= p_du) if s[t - 1] else (u[t] < p_ud)

    # Return the complete up/down schedule for this component.
    return s


def schedule(seed, n_epochs, sites, avail, rho, kappa):
    # Build the full network outage schedule.
    #
    # `sites` maps each replica ID to its site, for example:
    # {"r1": "S1", "r2": "S1", "r3": "S2"}.
    #
    # A link between replicas a and b is DOWN if:
    # - that specific link has its own outage, OR
    # - replica a's site is down, OR
    # - replica b's site is down.
    #
    # This lets the experiment model both individual link failures and
    # correlated failures that affect multiple replicas at the same site.

    # Split the target downtime between site-level and individual-link failures.
    #
    # q_site is the probability that one site is down in an epoch.
    # q_link is the probability that an individual link is down independently
    # of the site outages at its endpoints.
    #
    # The formula matches the overall link availability to `avail`:
    # P(link up) = (1 - q_link) * (1 - q_site)^2
    #
    # kappa controls where the downtime comes from:
    # - kappa = 0: no site-level outages; downtime comes from individual links
    # - kappa = 1: no independent link outages; downtime comes from site failures
    # - between 0 and 1: downtime is split between both types
    q_site, q_link = 1 - avail ** (kappa / 2), 1 - avail ** (1 - kappa)

    # Create a NumPy random generator from the experiment seed.
    # Every generated schedule is reproducible when the same inputs are used.
    rng = np.random.default_rng(seed)

    # Sort replica IDs so link generation follows a stable, predictable order.
    ids = sorted(sites)

    # Generate one independent Markov-chain schedule for every unordered replica pair.
    # Each pair represents a bidirectional Raft link between two replicas.
    #
    # The i + 1 slice avoids duplicate pairs and self-links:
    # (r1, r2) is generated once, rather than also generating (r2, r1).
    links = {(a, b): chain(rng, n_epochs, q_link, rho)
             for i, a in enumerate(ids) for b in ids[i + 1:]}

    # Generate one outage schedule per distinct site.
    # Replicas assigned to the same site share this site-level failure state.
    # This is what creates correlated outages across replicas at one location.
    site_down = {s: chain(rng, n_epochs, q_site, rho)
                 for s in sorted(set(sites.values()))}

    # Return both parts of the schedule:
    # - links: independent link-level outages for each replica pair
    # - site_down: shared outage state for each site
    #
    # The injector combines these states to decide which links and replicas
    # should actually be disconnected at each epoch.
    return links, site_down