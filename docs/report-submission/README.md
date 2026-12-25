# CryptoGuard | IT4043E, Group 2

The English report has eleven chapters and seven appendices. Use `main.tex` as the root document. This folder is self-contained for typesetting.

## Compile

Import the Overleaf ZIP as a new project, choose XeLaTeX and set the main document to `main.tex`. The source ZIP has the same root and includes the editable diagrams, supporting data and offline checks. The shorter upload ZIP contains only the typesetting inputs.

For a local build with TeX Live and latexmk, run this from the directory containing `main.tex`.

```sh
latexmk -xelatex -interaction=nonstopmode -halt-on-error main.tex
```

If running XeLaTeX manually, repeat until the contents and cross-references settle. The bibliography is in `references.tex`. The existing figures are included as vector PDFs and PNG captures. Compilation requires neither a diagram editor nor a running service.

## Editing

- `metadata.tex` contains the roster and course information. `style.tex` sets the layout. `front/` contains the cover, abstract and terminology.
- `chapters/` has one top-level file per chapter. Chapter 9 includes five files under `results/`. Chapter 10 includes a separate file per role under `lessons/` and ends with the proposed joint test.
- R1 covers deployment in Chapter 8, R2 acquisition in Chapter 4, R3 detection in Chapter 5, R4 historical and graph processing in Chapter 6 and R5 learning and serving in Chapter 7. The output summary and joint experiments span roles.
- `appendices/` separates individual work, routes, settings, event records, offline checks, repeat protocol and component map. Update Appendix A together with the roster if the assignment changes.
- Use `\label` and `\ref` for cross-references. Some diagram headings include their figure number. Keep those in sync if the order changes.

## Visual sources

Each native file under `diagrams/` has a PDF with the same base name in `figures/`. Open the eight .excalidraw files in Excalidraw and the three .drawio files in diagrams.net. The compact view is Figure 3.1 and the expanded map is Figure G.1. The two other Draw.io diagrams explain the repeated write and the aggregated OKX item.

Run `python diagrams/render.py` with ReportLab from the project root only when regenerating the two programmatic diagrams and the event chart. It replaces the system and retry XML and vector PDFs from shared geometry, then reads `evidence/weighted-events.csv` to produce `figures/outcomes.pdf`. It uses Arial if available under Windows and otherwise Helvetica. Preserve manual edits to those XML files before regenerating. The other diagrams should be edited in their native applications and exported under the same names.

## Scope of the evidence

With Python 3.11, run `python evidence/check_results.py`. This checks the arithmetic from the supplied extracts and recorded test outcomes. See `evidence/README.md` and Appendix E for provenance and limitations. Repeating a distributed experiment requires the application, deployment and data described in Appendix F. The local screenshots document earlier observations. The exercise at the end of Chapter 10 is proposed work.
