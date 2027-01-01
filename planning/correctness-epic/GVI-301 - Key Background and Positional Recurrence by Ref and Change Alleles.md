# GVI-301: Key Background and Positional Recurrence by Ref and Change Alleles

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/analysis.py`

## Motivation and expected outcome

`add_background_mutations` and `add_candidate_pos_mutations` grouped solely on `(chromo, pos)` and `(pool, chromo, pos)` without including `(ref, change)`. By contrast, `VcfExporter` keys variant annotations on `(chrom, pos, ref, alt)`. At multi-allelic sites or coordinates where two distinct substitutions occur independently (for example, `C→T` in one pool and `C→A` in another), grouping only by coordinate falsely classifies both alleles as shared background (or sibling positional hits).

Testing raw `(ref, change)` matching against real historical SnpEff TXT cohorts revealed a critical subtlety: legacy SnpEff TXT callers emit IUPAC ambiguity codes for heterozygous SNVs (for example, `G→R` for `G/A` or `C→Y` for `C/T`). Matching raw strings literally breaks background subtraction whenever a parental control or sibling pool is heterozygous (`G→R`) while another pool is homozygous (`G→A`). Canonicalizing single-nucleotide IUPAC ambiguity codes by subtracting the `ref` base (so `G→R` maps to `A` and `C→Y` maps to `T`, while `C→M` maps to `A` and stays distinct from `C→T`) preserves accurate allele-level separation without breaking real-world Hom/Het matching.

## Acceptance criteria

- [x] `add_background_mutations(df)` groups on canonicalized `(chromo, pos, ref, alt)` when both `c.ref` and `c.change` are present, falling back to `[c.chromo, c.pos]` otherwise.
- [x] `add_candidate_pos_mutations(df)` groups on canonicalized `(pool, chromo, pos, ref, alt)` when both `c.ref` and `c.change` are present, falling back to `[c.pool, c.chromo, c.pos]` otherwise.
- [x] Single-nucleotide IUPAC ambiguity codes are resolved to implied non-reference base(s) during grouping without mutating the exported `ref`/`change` columns.
- [x] Unit tests verify `C→T` vs. `C→A` (and `C→T` vs. `C→M`) stay separate, while `G→A` vs. `G→R` and `C→T` vs. `C→Y` match as the same allele.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-301`.
