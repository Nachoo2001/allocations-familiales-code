# Allocations Familiales — EDP Analysis

R code for an analysis of France's child benefits reform using the **EDP**
(*Échantillon Démographique Permanent*), a large administrative panel dataset
managed by INSEE.

Produced during a research assistantship at **Sciences Po – LIEPP** (2025–2026).

---

## Project

France reformed its main child benefit (*allocations familiales*) in 2015,
shifting from a universal to a means-tested scheme. This code estimates the
causal effect of that reform on eligible households using a
**Difference-in-Differences** design.

## What the code does

1. **Sample construction** — isolates households with two or more children from
   the EDP
2. **Data merging** — links EDP records with fiscal data and census information
   to build a longitudinal household panel
3. **Data cleaning** — harmonises variables across sources and prepares the
   analysis dataset
4. **DiD estimation** — compares eligible and non-eligible households before and
   after the 2015 reform

## Repository structure

| File | Description |
|---|---|
| `analysis.R` | Main script — sample construction, data merging, cleaning, and DiD estimation |

## Data

The analysis uses the EDP administrative dataset (INSEE), linked with fiscal
and census records. Access requires authorisation from INSEE/CASD. The data
cannot be shared publicly.

## Dependencies

R. Main packages: `dplyr`, `fixest`, `tidyr`
