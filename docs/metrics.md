# Metric definitions

The semantic model's TMDL files contain the implemented DAX definitions.

| Metric | Definition |
|---|---|
| Scheduled Flights | Flight fact rows in the current context, including cancelled/diverted records |
| Departure Eligible | Not cancelled, with nonblank signed departure delay |
| Arrival Eligible | Not cancelled, not diverted, with nonblank signed arrival delay |
| Departure / Arrival Delayed 15+ | Corresponding eligible records with signed delay ≥15 minutes |
| Departure / Arrival Delay Rate | Corresponding delayed 15+ count / eligible count |
| Cancellation Rate | Cancelled count / Scheduled Flights |
| Diversion Rate | Diverted count / Scheduled Flights |
| P90 departure delay | Inclusive 90th percentile of departure-delay minutes on the eligible delayed 15+ cohort |
| Share 60+ Among Delayed Flights | Eligible departure delays ≥60 minutes / eligible departure delays ≥15 minutes |
| Departure delay mix | Mutually exclusive eligible-departure groups: ≤0, >0–<15, 15–<60, ≥60 minutes |
| Origins / Routes in Selection | Distinct origin / directed-route keys present in filtered fact records |

Departure/arrival eligibility and cancellation/diversion cohorts differ. Their percentages must not be added into a single disruption rate.

## Comparisons

- The origin system benchmark removes origin filters while preserving other applicable filters, including date and airline.
- Monthly gap is the origin departure delay rate minus the system rate in the same month, in percentage points.
- Contribution is a share of delayed/disrupted flight counts within the relevant selected scope; it is not a delay rate.
- Top-10 contribution/rate views select entities by delayed-flight count. Severity must be read alongside cohort size.
- Routes are directed: A → B and B → A are distinct.
- Weekly grouping uses week-start dates; hourly grouping uses origin-local scheduled departure time.

## Verified full-year baseline

| Measure | Value |
|---|---:|
| Scheduled Flights | 7,001,619 |
| Departure Eligible | 6,898,743 |
| Arrival Eligible | 6,879,484 |
| Departure Delayed 15+ | 1,499,155 |
| Arrival Delayed 15+ | 1,534,638 |
| Cancelled Flights | 102,876 |
| Diverted Flights | 19,258 |
| Departure Delay Rate | 21.73% |
| Arrival Delay Rate | 22.31% |
| Cancellation Rate | 1.47% |
| Diversion Rate | 0.28% |
| P90 departure delay, delayed 15+ | 153 minutes |

These are 2025 full-year checks, not fixed targets for filtered visuals. Comparisons do not isolate causes or adjust for differing airline, route, hour or seasonal mixes.
