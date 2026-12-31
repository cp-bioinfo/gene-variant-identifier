"""Command-line interface for Gene Variant Identifier."""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Annotated

import typer

from gvi import GeneVariantIdentifier, __version__
from gvi import columns as c
from gvi.filters import BooleanFilterTree, FilterConfigError

logger = logging.getLogger(__name__)

app = typer.Typer(
    name="gene-variant-identifier",
    help=(
        "Compare pools of genetic variants to separate background mutations from "
        "positional and gene-level candidates."
    ),
    add_completion=False,
)


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"gene-variant-identifier {__version__}")
        raise typer.Exit()


def _parse_columns(
    columns: list[str] | None,
    columns_file: Path | None,
) -> list[str] | None:
    if columns and columns_file is not None:
        raise typer.BadParameter("Specify either --columns or --columns-file, not both.")

    if columns_file is not None:
        if not columns_file.is_file():
            raise typer.BadParameter(f"Columns file not found: {columns_file}")
        parsed: list[str] = []
        with columns_file.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.split("#", 1)[0].strip()
                if stripped:
                    parsed.extend(part.strip() for part in stripped.split(",") if part.strip())
        return parsed

    if columns:
        parsed = []
        for entry in columns:
            parsed.extend(part.strip() for part in entry.split(",") if part.strip())
        return parsed

    return None


def _configure_logging(verbose: bool, quiet: bool) -> None:
    if quiet:
        level = logging.ERROR
    elif verbose:
        level = logging.DEBUG
    else:
        level = logging.INFO
    logging.basicConfig(
        level=level,
        format="%(levelname)s %(name)s: %(message)s",
        force=True,
    )


@app.command()
def run(
    pool_root: Annotated[
        Path,
        typer.Argument(
            help="Directory containing pool sub-directories of SnpEff TXT or VCF files.",
        ),
    ],
    filters: Annotated[
        Path | None,
        typer.Option(
            "--filters",
            "-f",
            help=(
                "Path to filter YAML (top-level rule list or legacy config with 'Filters:'). "
                "Defaults to auto-discovered <pool_root>/gene_variant_identifier.yaml."
            ),
        ),
    ] = None,
    columns: Annotated[
        list[str] | None,
        typer.Option(
            "--columns",
            "-c",
            help="Output column keys (repeatable or comma-separated). Overrides YAML 'Select Columns'.",
        ),
    ] = None,
    columns_file: Annotated[
        Path | None,
        typer.Option(
            "--columns-file",
            help="File listing output column keys (one per line; '#' comments ignored).",
        ),
    ] = None,
    flagged_genes: Annotated[
        Path | None,
        typer.Option(
            "--flagged-genes",
            help="Path to flagged-genes Excel workbook. Overrides YAML 'Flagged Genes Path'.",
        ),
    ] = None,
    flagged_gene_details: Annotated[
        bool | None,
        typer.Option(
            "--flagged-gene-details/--no-flagged-gene-details",
            help="Include per-sheet flagged gene indicator columns. Overrides YAML setting.",
        ),
    ] = None,
    output: Annotated[
        Path | None,
        typer.Option(
            "--output",
            "-o",
            help="Output file path (e.g. report.xlsx) or basename prefix.",
        ),
    ] = None,
    export_format: Annotated[
        str,
        typer.Option(
            "--format",
            help="Registered output exporter format.",
        ),
    ] = "xlsx",
    gene_id_pattern: Annotated[
        str | None,
        typer.Option(
            "--gene-id-pattern",
            help=(
                "Regex pattern for valid gene IDs (default: Arabidopsis AT*G*****). "
                "Pass empty string '' to accept arbitrary gene IDs."
            ),
        ),
    ] = None,
    hom_value: Annotated[
        str,
        typer.Option(
            "--hom-value",
            help="Value in the 'hh' column representing homozygous variants.",
        ),
    ] = c.hom,
    verbose: Annotated[
        bool,
        typer.Option("--verbose", "-v", help="Enable verbose debug logging and full tracebacks."),
    ] = False,
    quiet: Annotated[
        bool,
        typer.Option("--quiet", "-q", help="Suppress informational log output."),
    ] = False,
    version: Annotated[
        bool | None,
        typer.Option(
            "--version",
            "-V",
            callback=_version_callback,
            is_eager=True,
            help="Print version and exit.",
        ),
    ] = None,
) -> None:
    """Run multi-pool genetic variant comparison and export candidate reports."""
    _configure_logging(verbose=verbose, quiet=quiet)

    try:
        selected_columns = _parse_columns(columns, columns_file)
        filter_tree = BooleanFilterTree.from_yaml(filters) if filters is not None else None
        resolved_gene_pattern = (
            c.DEFAULT_GENE_ID_REGEX if gene_id_pattern is None else gene_id_pattern
        )

        identifier = GeneVariantIdentifier(
            str(pool_root),
            filters=filter_tree,
            select=selected_columns,
            flagged_genes_path=str(flagged_genes) if flagged_genes is not None else None,
            flagged_genes_details=flagged_gene_details,
            output_basename=str(output) if output is not None else None,
            exporter_format=export_format,
            gene_id_pattern=resolved_gene_pattern,
            hom_value=hom_value,
        )

        logger.info(
            "Starting GVI v%s on %s (%d pools, %d files)",
            __version__,
            pool_root,
            len(identifier.pool_dirs),
            len(identifier.loader_map),
        )
        outfile = identifier.apply()
        if identifier.vcf_provenance:
            logger.info(
                "Captured VCF header provenance for %d source file(s)",
                len(identifier.vcf_provenance),
            )
        typer.echo(outfile)
    except typer.BadParameter:
        raise
    except (RuntimeError, ValueError, OSError, FilterConfigError) as exc:
        if verbose:
            raise
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc


def main(argv: list[str] | None = None) -> None:
    if argv is not None:
        sys.argv = [sys.argv[0], *argv]
    app()


if __name__ == "__main__":
    main()
