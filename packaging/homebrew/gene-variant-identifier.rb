# Draft Homebrew formula for Gene Variant Identifier (GVI-107).
# Installs the CLI (`gvi`, `gene-variant-identifier`) and localhost bridge (`gvi-serve`)
# on macOS ARM64/x86_64 and Linux without Apple Developer notarization fees.
class GeneVariantIdentifier < Formula
  include Language::Python::Virtualenv

  desc "Compare multiple pools of genetic variants to identify candidate mutations"
  homepage "https://github.com/cp-bioinfo/gene-variant-identifier"
  url "https://github.com/cp-bioinfo/gene-variant-identifier/archive/refs/tags/v0.2.0.tar.gz"
  sha256 "b839fe23cd674be7cc9c65d99e22380fa7ce6dc4510082aa72bbb354bb9f72f9"
  license "MIT"

  depends_on "python@3.13"

  def install
    virtualenv_install_with_resources
  end

  test do
    assert_match "gene-variant-identifier 0.2.0", shell_output("#{bin}/gvi --version")
  end
end
