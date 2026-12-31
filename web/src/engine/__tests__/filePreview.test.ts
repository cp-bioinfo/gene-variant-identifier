import { gzipSync } from "fflate";
import { describe, expect, it } from "vitest";
import { FilePreviewSession } from "../filePreview.ts";
import { GuardrailError } from "../limits.ts";

const enc = new TextEncoder();

describe("FilePreviewSession paging, line filtering, gzip support, and safety", () => {
  it("pages through plain text files preserving 1-based line numbers and CRLF stripping", () => {
    const rawLines = [
      "# Chromo\tPosition\tGene_ID",
      ...Array.from({ length: 125 }, (_, i) => `chr1\t${1000 + i}\tAT1G${String(i).padStart(5, "0")}`),
    ];
    const text = rawLines.join("\r\n") + "\r\n";
    const session = new FilePreviewSession("pool_1/sample.txt", enc.encode(text));

    const p1 = session.query({
      search: "",
      caseSensitive: false,
      useRegex: false,
      lineKind: "all",
      page: 1,
      pageSize: 50,
    });
    expect(p1.totalLines).toBe(126);
    expect(p1.matchedLines).toBe(126);
    expect(p1.totalPages).toBe(3);
    expect(p1.lines).toHaveLength(50);
    expect(p1.lines[0]).toEqual({
      lineNumber: 1,
      text: "# Chromo\tPosition\tGene_ID",
      isHeader: true,
    });
    expect(p1.lines[1]).toEqual({
      lineNumber: 2,
      text: "chr1\t1000\tAT1G00000",
      isHeader: false,
    });

    const p3 = session.query({
      search: "",
      caseSensitive: false,
      useRegex: false,
      lineKind: "all",
      page: 3,
      pageSize: 50,
    });
    expect(p3.page).toBe(3);
    expect(p3.lines).toHaveLength(26);
    expect(p3.lines[0]!.lineNumber).toBe(101);
    expect(p3.lines[25]!.lineNumber).toBe(126);
    expect(p3.lines[25]!.text).toBe("chr1\t1124\tAT1G00124");

    // Out-of-bounds page clamps cleanly to last page
    const pClamped = session.query({
      search: "",
      caseSensitive: false,
      useRegex: false,
      lineKind: "all",
      page: 999,
      pageSize: 50,
    });
    expect(pClamped.page).toBe(3);
  });

  it("filters by substring, case sensitivity, regex, and header/data kind while paging matches", () => {
    const lines = [
      "##fileformat=VCFv4.2",
      "##INFO=<ID=ANN,Type=String>",
      "#CHROM\tPOS\tREF\tALT\tINFO",
      ...Array.from(
        { length: 40 },
        (_, i) => `chr1\t${100 + i}\tA\tG\t${i % 2 === 0 ? "STOP_GAINED" : "missense_variant"}`,
      ),
    ];
    const gzBytes = gzipSync(enc.encode(lines.join("\n")));
    const session = new FilePreviewSession("pool_1/sample.vcf.gz", gzBytes);

    // Gzip metadata detected
    const headersOnly = session.query({
      search: "",
      caseSensitive: false,
      useRegex: false,
      lineKind: "headers",
      page: 1,
      pageSize: 10,
    });
    expect(headersOnly.wasGzipped).toBe(true);
    expect(headersOnly.totalLines).toBe(43);
    expect(headersOnly.matchedLines).toBe(3);
    expect(headersOnly.lines.map((l) => l.lineNumber)).toEqual([1, 2, 3]);

    // Case-insensitive search paged across 20 matching data lines (10 per page)
    const searchP1 = session.query({
      search: "stop_gained",
      caseSensitive: false,
      useRegex: false,
      lineKind: "data",
      page: 1,
      pageSize: 10,
    });
    expect(searchP1.matchedLines).toBe(20);
    expect(searchP1.totalPages).toBe(2);
    expect(searchP1.lines[0]!.lineNumber).toBe(4);
    expect(searchP1.lines[9]!.lineNumber).toBe(22);

    const searchP2 = session.query({
      search: "stop_gained",
      caseSensitive: false,
      useRegex: false,
      lineKind: "data",
      page: 2,
      pageSize: 10,
    });
    expect(searchP2.lines).toHaveLength(10);
    expect(searchP2.lines[0]!.lineNumber).toBe(24);

    // Case-sensitive mismatch returns 0
    const caseMiss = session.query({
      search: "stop_gained",
      caseSensitive: true,
      useRegex: false,
      lineKind: "all",
      page: 1,
      pageSize: 10,
    });
    expect(caseMiss.matchedLines).toBe(0);
    expect(caseMiss.lines).toEqual([]);

    // Safe regex filtering works and ReDoS patterns are rejected
    const regexMatch = session.query({
      search: "\\t10[024]\\t",
      caseSensitive: false,
      useRegex: true,
      lineKind: "data",
      page: 1,
      pageSize: 10,
    });
    expect(regexMatch.matchedLines).toBe(3);
    expect(regexMatch.lines.map((l) => l.lineNumber)).toEqual([4, 6, 8]);

    expect(() =>
      session.query({
        search: "((a+))+",
        caseSensitive: false,
        useRegex: true,
        lineKind: "all",
        page: 1,
        pageSize: 10,
      }),
    ).toThrow(GuardrailError);
  });

  it("handles empty files gracefully", () => {
    const session = new FilePreviewSession("pool_1/empty.txt", new Uint8Array(0));
    const res = session.query({
      search: "",
      caseSensitive: false,
      useRegex: false,
      lineKind: "all",
      page: 1,
      pageSize: 50,
    });
    expect(res.totalLines).toBe(0);
    expect(res.matchedLines).toBe(0);
    expect(res.totalPages).toBe(1);
    expect(res.lines).toEqual([]);
  });
});
