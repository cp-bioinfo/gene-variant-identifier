/**
 * Release-version-specific citation formatting helpers for the Web UI footer.
 */

import pkg from "../../package.json";

export const REPO_URL = "https://github.com/cp-bioinfo/gene-variant-identifier";
export const RELEASE_YEAR = 2026;

export const APP_VERSION: string =
  typeof __APP_VERSION__ !== "undefined" ? __APP_VERSION__ : pkg.version;

export function releaseTagUrl(version: string = APP_VERSION): string {
  return `${REPO_URL}/releases/tag/v${version}`;
}

export function formatPlainCitation(
  version: string = APP_VERSION,
  year: number = RELEASE_YEAR,
): string {
  return `Phillips, C. (${year}). Gene Variant Identifier (v${version}) [Computer software]. ${releaseTagUrl(version)}`;
}

export function formatBibtexCitation(
  version: string = APP_VERSION,
  year: number = RELEASE_YEAR,
): string {
  const safeVer = version.replace(/[^0-9A-Za-z]+/g, "_");
  return [
    `@software{Phillips${year}GVI_v${safeVer},`,
    `  author  = {Phillips, Chris},`,
    `  title   = {Gene Variant Identifier},`,
    `  version = {v${version}},`,
    `  year    = {${year}},`,
    `  url     = {${releaseTagUrl(version)}}`,
    `}`,
  ].join("\n");
}
