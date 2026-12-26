# CryptoGuard | IT4043E, Group 2

[Read the CryptoGuard report (PDF)](CryptoGuard-Report.pdf)

The English report has eleven chapters and seven appendices. Use `main.tex` as the root document. This folder is self-contained for typesetting.

## Compile

To use Overleaf, zip the contents of this folder with `main.tex` at the archive root. Omit `build/` and the compiled `CryptoGuard-Report.pdf`. Upload the archive as a new project, select XeLaTeX and set `main.tex` as the main document.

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
- Use `\label` and `\ref` for cross-references. LaTeX numbers the figures and tables.

## Visual sources

The 16 Excalidraw scenes and 3 Draw.io files under `diagrams/` have matching vector PDFs under `figures/`. The charts and experiment diagrams read the GVT, weighted-event, partition replay and simulated-latency CSV files under `evidence/`. The two UI captures are unchanged. Figure 3.1 is the compact system view. Appendix G includes all eight paths.

The reproducible source for both the vector PDFs and the editable layouts is `diagrams/render.py`. From the report root, use Python 3.10+ and ReportLab (tested with 4.4.9). The script uses Arial on Windows and Helvetica as a fallback. No Python or diagram tools are needed to compile the TeX files.

- Run `python diagrams/render.py overview graph` to regenerate just those two pairs. Use any filename stem as a target.
- Run `python diagrams/render.py outcomes latency gvt-event` for the three CSV charts only.
- Running without targets replaces all generated scenes, XML and charts. Back up manual editor changes first. For an editor-only change, export the drawing as a vector PDF with the same stem and avoid regenerating that target. Native editors may substitute fonts or adjust line ends.
- Use XeLaTeX after any figure change. Inspect captions and references as well as the artwork. The deposit lifecycle is embedded in the Chapter 6 table. The V1 comparison matrix is a native table in `chapters/05-detection.tex`.

## Scope of the evidence

With Python 3.11, run `python evidence/check_results.py`. This checks the arithmetic from the supplied extracts and recorded test outcomes. See `evidence/README.md` and Appendix E for provenance and limitations. Repeating a distributed experiment requires the application, deployment and data described in Appendix F. The local screenshots document earlier observations. The exercise at the end of Chapter 10 is proposed work.
