import { useEffect, useState } from "react";
import {
  ArrowLeft,
  ArrowRight,
  ExternalLink,
  FolderKanban,
  Play,
  ShieldCheck,
  SlidersHorizontal,
  Table2,
  X,
} from "lucide-react";

export const REPO_URL = "https://github.com/cp-bioinfo/gene-variant-identifier";
export const TOUR_STORAGE_KEY = "gvi_tour_seen_v1";

export function hasSeenTour(): boolean {
  try {
    return window.localStorage.getItem(TOUR_STORAGE_KEY) === "1";
  } catch {
    return false;
  }
}

export function markTourSeen(): void {
  try {
    window.localStorage.setItem(TOUR_STORAGE_KEY, "1");
  } catch {
    // Ignore storage restrictions (e.g. strict Safari private browsing)
  }
}

interface GuidedTourModalProps {
  onClose: () => void;
  onTrySampleData: () => void;
}

const TOTAL_STEPS = 4;

export function GuidedTourModal({ onClose, onTrySampleData }: GuidedTourModalProps) {
  const [step, setStep] = useState(0);

  useEffect(() => {
    function handleKey(e: KeyboardEvent) {
      if (e.key === "Escape") onClose();
    }
    document.addEventListener("keydown", handleKey);
    return () => document.removeEventListener("keydown", handleKey);
  }, [onClose]);

  const iconUrl = `${import.meta.env.BASE_URL}icon.svg`;

  return (
    <div className="modal-backdrop" onClick={onClose} role="dialog" aria-modal="true" aria-labelledby="tour-title">
      <div className="modal-panel tour-modal" onClick={(e) => e.stopPropagation()}>
        <div className="row-flex" style={{ justifyContent: "space-between", marginBottom: 14 }}>
          <div className="row-flex" style={{ gap: 10 }}>
            <img src={iconUrl} alt="" width={32} height={32} className="brand-icon" />
            <div>
              <h2 id="tour-title" style={{ margin: 0, fontSize: 17 }}>
                Welcome to Gene Variant Identifier
              </h2>
              <div className="muted" style={{ fontSize: 12 }}>
                Quick walkthrough • Step {step + 1} of {TOTAL_STEPS}
              </div>
            </div>
          </div>
          <button
            type="button"
            className="btn btn-sm"
            onClick={onClose}
            aria-label="Close quick guide"
          >
            <X size={14} />
          </button>
        </div>

        <div className="tour-body">
          {step === 0 && (
            <div className="tour-step-content">
              <p style={{ marginTop: 0 }}>
                Compare genetic variants across multiple mutant pools to subtract background
                mutations and spotlight enriched candidate alleles — without installing software or
                using the command line.
              </p>

              <div className="tour-callout">
                <ShieldCheck size={18} color="#15803d" style={{ flexShrink: 0, marginTop: 2 }} />
                <div>
                  <strong>Private by design:</strong> Everything runs locally inside your browser.
                  Works 100% offline, nothing is ever uploaded anywhere, and there are no trackers
                  or telemetry.
                </div>
              </div>

              <div className="tour-sample-box">
                <div>
                  <strong>Want to see it in action right now?</strong>
                  <div className="muted" style={{ fontSize: 12.5 }}>
                    Load a small bundled multi-pool dataset and jump straight into the interactive
                    results table.
                  </div>
                </div>
                <button
                  type="button"
                  className="btn btn-primary btn-sm"
                  onClick={onTrySampleData}
                >
                  <Play size={13} /> Try Sample Data
                </button>
              </div>
            </div>
          )}

          {step === 1 && (
            <div className="tour-step-content">
              <div className="tour-step-heading">
                <FolderKanban size={18} color="#2563eb" />
                <h3>Step 1: Organize &amp; Drop Your Pools</h3>
              </div>
              <p>
                Put each mutant pool&apos;s variant files in its own subfolder (for example,{" "}
                <code>pool_1/</code>, <code>pool_2/</code>, and an optional <code>parental/</code>{" "}
                control folder), then drag the whole experiment folder into{" "}
                <strong>1. Pools &amp; Files</strong>.
              </p>
              <ul className="tour-list">
                <li>
                  Accepts SnpEff <code>.txt</code> / <code>.tsv</code> tables as well as{" "}
                  <code>.vcf</code> and compressed <code>.vcf.gz</code> files.
                </li>
                <li>
                  If your folder already includes a filter config (
                  <code>gene_variant_identifier.yaml</code>) or a{" "}
                  <code>flagged_genes.xlsx</code> spreadsheet, they load automatically.
                </li>
                <li>
                  You can also add individual files to a named pool or rename pools inline.
                </li>
              </ul>
            </div>
          )}

          {step === 2 && (
            <div className="tour-step-content">
              <div className="tour-step-heading">
                <SlidersHorizontal size={18} color="#2563eb" />
                <h3>Step 2 &amp; 3: Filter Noise &amp; Flag Genes of Interest</h3>
              </div>
              <ul className="tour-list">
                <li>
                  <strong>Filters &amp; Columns:</strong> Click quick presets (like{" "}
                  <em>Quality ≥ 30</em> or <em>Exclude Synonymous</em>) to trim low-confidence or
                  silent calls. After running, check the <strong>Attrition Funnel</strong> to see
                  how many variants each rule removed.
                </li>
                <li>
                  <strong>Genes of Interest:</strong> Optionally paste gene IDs or upload an Excel
                  spreadsheet of pathways you care about. Any matching mutations get highlighted on
                  a dedicated tab.
                </li>
                <li>
                  Look for the <strong>(i)</strong> info icons anywhere in the app for plain-English
                  explanations of each setting.
                </li>
              </ul>
            </div>
          )}

          {step === 3 && (
            <div className="tour-step-content">
              <div className="tour-step-heading">
                <Table2 size={18} color="#2563eb" />
                <h3>Step 4: Read Color-Coded Results &amp; Export</h3>
              </div>
              <p style={{ marginBottom: 10 }}>
                After clicking <strong>Run Analysis</strong>, browse tabs, search, sort, or click
                any row to inspect full details. Colors match the exported Excel workbook:
              </p>

              <div className="legend-grid">
                <div className="legend-item legend-bg">
                  <span className="legend-swatch swatch-bg" />
                  <div>
                    <strong>Gray — Background</strong>
                    <div className="muted" style={{ fontSize: 12 }}>
                      Same exact variant seen in multiple pools (likely parental or background).
                    </div>
                  </div>
                </div>
                <div className="legend-item legend-pos">
                  <span className="legend-swatch swatch-pos" />
                  <div>
                    <strong>Yellow — Candidate Functional Sibling/Clone</strong>
                    <div className="muted" style={{ fontSize: 12 }}>
                      Shared by samples inside one pool and absent from all other pools.
                    </div>
                  </div>
                </div>
                <div className="legend-item legend-gene">
                  <span className="legend-swatch swatch-gene" />
                  <div>
                    <strong>Green — Candidate Enriched Allele</strong>
                    <div className="muted" style={{ fontSize: 12 }}>
                      Independent non-background mutations converging on the same gene across
                      samples.
                    </div>
                  </div>
                </div>
                <div className="legend-item legend-flagged">
                  <span className="legend-swatch swatch-flagged" />
                  <div>
                    <strong>Blue — Flagged Gene</strong>
                    <div className="muted" style={{ fontSize: 12 }}>
                      Falls in one of your custom Genes of Interest lists.
                    </div>
                  </div>
                </div>
              </div>

              <div className="muted" style={{ fontSize: 12.5, marginTop: 10 }}>
                Export color-coded <code>.xlsx</code> reports, filtered <code>.csv</code> tables,
                or <code>.vcf.gz</code> files. Full documentation and source code are available on{" "}
                <a href={REPO_URL} target="_blank" rel="noopener noreferrer" className="inline-link">
                  GitHub <ExternalLink size={12} style={{ verticalAlign: "-1px" }} />
                </a>
                .
              </div>
            </div>
          )}
        </div>

        <div className="tour-footer">
          <div className="tour-dots" aria-label="Walkthrough progress">
            {Array.from({ length: TOTAL_STEPS }, (_, idx) => (
              <button
                key={idx}
                type="button"
                className={`tour-dot ${idx === step ? "active" : ""}`}
                onClick={() => setStep(idx)}
                aria-label={`Go to step ${idx + 1}`}
                aria-current={idx === step ? "step" : undefined}
              />
            ))}
          </div>

          <div className="row-flex">
            <button type="button" className="btn btn-sm" onClick={onClose}>
              Skip
            </button>
            {step > 0 && (
              <button type="button" className="btn btn-sm" onClick={() => setStep((s) => s - 1)}>
                <ArrowLeft size={13} /> Back
              </button>
            )}
            {step < TOTAL_STEPS - 1 ? (
              <button
                type="button"
                className="btn btn-primary btn-sm"
                onClick={() => setStep((s) => s + 1)}
              >
                Next <ArrowRight size={13} />
              </button>
            ) : (
              <button type="button" className="btn btn-primary btn-sm" onClick={onClose}>
                Get Started
              </button>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
