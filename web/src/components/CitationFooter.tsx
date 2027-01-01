import { useState } from "react";
import { Check, Copy, ExternalLink } from "lucide-react";
import {
  APP_VERSION,
  RELEASE_YEAR,
  formatBibtexCitation,
  formatPlainCitation,
  releaseTagUrl,
} from "../utils/citation.ts";

export function CitationFooter() {
  const [copiedKind, setCopiedKind] = useState<"text" | "bibtex" | null>(null);

  async function copy(kind: "text" | "bibtex") {
    const content =
      kind === "text"
        ? formatPlainCitation(APP_VERSION, RELEASE_YEAR)
        : formatBibtexCitation(APP_VERSION, RELEASE_YEAR);
    try {
      await navigator.clipboard.writeText(content);
      setCopiedKind(kind);
      window.setTimeout(() => {
        setCopiedKind((prev) => (prev === kind ? null : prev));
      }, 2000);
    } catch {
      // Clipboard API unavailable (e.g., restricted context); ignore silently
    }
  }

  return (
    <footer className="app-footer" aria-label="Software citation">
      <div className="app-footer-inner">
        <div className="app-footer-text">
          <strong className="app-footer-label">Cite (v{APP_VERSION}):</strong>{" "}
          <span>
            Phillips, C. ({RELEASE_YEAR}). <em>Gene Variant Identifier</em> (v{APP_VERSION})
            [Computer software].{" "}
            <a
              href={releaseTagUrl(APP_VERSION)}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-link"
            >
              github.com/cp-bioinfo/gene-variant-identifier/releases/tag/v{APP_VERSION}{" "}
              <ExternalLink size={11} style={{ verticalAlign: "-1px" }} />
            </a>
          </span>
        </div>

        <div className="row-flex" style={{ gap: 6, flexShrink: 0 }}>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void copy("text")}
            title="Copy release-specific plain-text citation"
          >
            {copiedKind === "text" ? <Check size={12} /> : <Copy size={12} />}
            {copiedKind === "text" ? "Copied" : "Copy Citation"}
          </button>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void copy("bibtex")}
            title="Copy release-specific BibTeX entry"
          >
            {copiedKind === "bibtex" ? <Check size={12} /> : <Copy size={12} />}
            {copiedKind === "bibtex" ? "Copied BibTeX" : "BibTeX"}
          </button>
        </div>
      </div>
    </footer>
  );
}
