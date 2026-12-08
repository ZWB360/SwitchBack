# Park sessions in PySpark: design note

Written by: the owner. Reviewed before any code (via pull request).
Fill in each section in a few lines; say why, not only what.

## 1. The tables

For each of `ride_curation`, `park_polls` and `park_sessions`: its grain (one row
per what?), its keys, its columns and types, and how it is partitioned (if at all).

## 2. Where curation lives (decisions E6 and E12)

Choose one, and say why:

- (a) Build `ride_curation` in PySpark from the seed and bronze's
  `ride_overrides`, and let module 4's `dim_ride` read it: one copy of the rule
  (this reverses E6).
- (b) Keep dbt's `int_ride_curation` for `dim_ride`, and guard the Spark copy with
  an equivalence test: two copies of one rule.
- (c) Read curation from the published dbt warehouse: the lakehouse would then
  depend on gold (a cycle).

What changes for module 4?

## 3. The rules

The rules of each table, in your words, with the dbt line each comes from.

## 4. Thresholds

Where each threshold comes from, and how your functions receive it.

## 5. Ties and doubles

How you handle polls at one time (park 603), and how `operating_minutes` is compared.

## 6. How it is proven

The cases the dataset must hold (built from this list), and the
comparisons with dbt.

## 7. Going live, or not

Whether it should run on live data, what module 4 would read, and what that needs.
