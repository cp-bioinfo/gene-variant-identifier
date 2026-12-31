# Comparing GVI with Standard Bioinformatics CLI Pipelines

Gene Variant Identifier's core filtering and multi-pool counting logic can be reproduced on standard VCF inputs by piping `bcftools`, `SnpSift`, and `awk` (or DuckDB). This note maps each step to its standard CLI equivalent and summarizes when each approach fits best.

## Equivalent CLI pipeline sketch (`bcftools` + `SnpSift` + `awk`)

1. **Per-pool annotation filtering (equivalent to `BooleanFilterTree`):**
   ```bash
   SnpSift filter "(TYPE = 'snp' | VARTYPE = 'snp') & !(EFF[0].EFFECT = 'SYNONYMOUS_CODING')" \
     pool_1/eff_sample.vcf > pool_1.filtered.vcf
   ```
2. **Extract normalized variant table (`pool`, `sample`, `chrom`, `pos`, `gene_id`, `hom`):**
   ```bash
   bcftools query -f '[%CHROM\t%POS\t%REF\t%ALT\t%SAMPLE\t%INFO/HOM\t%INFO/ANN\n]' \
     pool_2.filtered.vcf
   ```
3. **Count background (cross-pool `(chrom, pos)`), positional candidates (within-pool `(pool, chrom, pos)`), and gene candidates (cross-pool `gene_id`):**
   ```bash
   awk -F'\t' '{
     bg[$3":"$4][$1]=1;
     cp[$1":"$3":"$4][$2]=1;
     cg[$5][$2]=1;
     rows[NR]=$0;
   } END {
     for (i=1; i<=NR; i++) {
       split(rows[i], f, "\t");
       bg_n = length(bg[f[3]":"f[4]]) - 1;
       cp_n = length(cp[f[1]":"f[3]":"f[4]]) - 1;
       cg_n = length(cg[f[5]]) - 1;
       print rows[i], bg_n, cp_n, cg_n;
     }
   }' variants.tsv
   ```

See [examples/seq_tools_comparison.py](../examples/seq_tools_comparison.py) for a self-contained runnable reference implementation verified against `GeneVariantIdentifier` on `tests/fixtures/vcf_pools/` in `tests/test_seq_tools_comparison.py`.

## Practical tradeoffs

| Dimension | `bcftools` / `SnpSift` / `awk` | Gene Variant Identifier (`gvi`) |
|---|---|---|
| **Multi-GB / cohort-scale VCF streaming** | Best choice (C/htslib streaming, minimal RAM) | In-memory pandas tables; best for small-to-medium EMS/mutant pool cohorts |
| **Mixed SnpEff TXT + VCF inputs** | Requires custom normalization glue | Built-in normalized schema & SnpEff 3.3c alias handling |
| **Turnkey collaborator deliverables** | Produces raw TSV/VCF | Formatted multi-sheet `.xlsx` with freeze panes, autofilters, conditional highlighting, and `%` ratios — plus provenance-preserving `.vcf`/`.vcf.gz`/`.bcf` |
| **Flagged-gene workbook joins** | Manual multi-sheet Excel parsing | Built-in multi-sheet Excel outer join with detail columns |
| **Config validation & desktop UX** | Ad-hoc shell scripts | Pydantic-validated YAML rules, per-rule attrition audits, CLI, and optional PySide6 GUI |
