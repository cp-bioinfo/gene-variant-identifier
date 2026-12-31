# TODO:

This project was written several years ago against Python 3.6 using older libs (e.g. pandas 0.23).

The `planning` directory is like a simple ticket system of Jira-style tickets (Epics, Stories, etc.) represented as simple markdown files with text-based checklists.

The first task is to flesh out the rest of the markdown tickets - adding to and altering the structure of the files and folders within this `modernization-epic` directory (or 'upgrading' it to a Jira-esque Initiative if you'd like). This rough road map was also made years ago and is worth its own scrutiny, but the overall theme is to at least make what is here up to date (a decade later it seems), and professional enough to be proud of, and maybe even used more. The plan is to start as a monorepo of at least three distinct sub-projects, but this also isn't set in stone.

The zeroth task is to give a deep, professional review of this plan, including research into what it takes to bring it up to today's Python & dep versions, best practices in scientific python since, etc.

(also - the 0.5th task is to update the two sections specified with `<!--` comments above them in `AGENTS.md` to the structure of this repo (and to keep them - and the agent docs in general - up to date)

This rough version is already referenced in published research so it must not 'break userspace' so to speak - i.e. it should be well guarded in unit tests that do no regress throughout the evolution of the code base.

I realize most of what's done here can likely be reproduced with a handful of existing, popular seq tools piped together, but that's not the point of this exercise (but can be a tack-on task after all is said and done for fun).


Tasks:

- [✅] Create this initial draft of the top-level epic.
- [ ] Add additional details for the following:
  1. Configurable Pandas Filter
      - Core Lib
      - Yaml Loader
      - **TODO:** `pd.query`-compatible String Parser
      - resources:
          - https://bpw1621.com/archive/extending-pandas/
  2. Main Compare Pipe
      - Uses yaml-loaded pandas filter
      - Extendable **_Import_** support, includes:
          - VCF Importers
          - SnpEff Importers
      - Extendable **_Export_** support, includes:
          - Current custom `.xlsx` style
          - VCF (big **TODO** for later)
      - Flagged Gene Support
      - Docs on how to Extend Importer/Exporters
      - CLI App
          - Uses core lib
          - takes params:
              - Filter yaml path
                  - note: reformat current to remove following params
              - Selected Output Columns
                  - as param list (aws-cli style? string list?)
                  - as simple file
              - flagged gene file path
              - flagged gene file details boolean
  3. Gui App
      - uses Compare Lib
      - has super basic loader
      - **TODO:** UX overhaul

