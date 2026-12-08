# Wiley "PDF Design" template (USG.cls)

Source: https://authorservices.wiley.com/asset/WileyDesign.zip, folder
"OD-TwoColumn (Nov 2026)/Wiley Standard PDF Layout", downloaded 2026-12-09.
The archive carries no licence file; `author-guidelines-2026.pdf` is Wiley's
guide to the template. `Optimal-Design-layout.tex`/`.pdf` are Wiley's sample.

Kept: the class, the style files it loads, the numbered BibTeX style and sample
bibliography, the sample, and the logos as PDF. Dropped: EPS images, the bundled
STIX font files (the class uses the `stix2` package), and LaTeX build leftovers.

Local changes, needed to build with Tectonic (XeTeX, case-sensitive file system):

- `lettersp.sty`: the archive ships `LETTERSP.STY`; the class loads `lettersp`.
- `images/*.pdf`: the archive's `*-eps-converted-to.pdf` files renamed; Tectonic's
  xdvipdfmx cannot include EPS.
- `USG.cls` line 1620: the header logo is `images/Wiley_logo` (PDF) instead of
  `Wiley_logo.eps`.
- `USG.cls` line 1057: the "open access" badge beside the article type is commented
  out; the manuscript is submitted on the subscription route.

Reference style: class option `[ASNA]` gives numbered citations but selects
`wileyNJD-Chicago.bst`, which doubles the comma before the last author and fails on
corporate authors; `../main.tex` swaps in natbib's `unsrtnat` (numbered, citation
order). Free Format submission accepts any consistent style.

Build: `../build.sh` (Tectonic; adds this folder to the TeX search path).
